package com.speedtest.tv

import android.content.Context
import android.content.Intent
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.animation.core.animateFloatAsState
import androidx.compose.animation.core.tween
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.compose.ui.window.Dialog
import androidx.compose.ui.window.DialogProperties
import androidx.core.content.FileProvider
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import androidx.lifecycle.viewmodel.compose.viewModel
import androidx.navigation.compose.NavHost
import androidx.navigation.compose.composable
import androidx.navigation.compose.rememberNavController
import androidx.room.*
import androidx.compose.material3.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.File
import java.io.FileOutputStream
import java.text.SimpleDateFormat
import java.util.*
import java.util.concurrent.TimeUnit

const val GITHUB_REPO = "AvedEd/SpeedTestTV"
const val CURRENT_VERSION = "0.0.2"

// --- 1. DATABASE ---
@Entity(tableName = "speed_tests")
data class SpeedTestEntity(@PrimaryKey(autoGenerate = true) val id: Long = 0, val timestamp: Long, val downloadMbps: Double, val uploadMbps: Double, val pingMs: Double, val jitterMs: Double)

@Dao
interface SpeedTestDao {
    @Insert suspend fun insert(test: SpeedTestEntity)
    @Query("SELECT * FROM speed_tests ORDER BY timestamp DESC LIMIT 50") fun getAll(): kotlinx.coroutines.flow.Flow<List<SpeedTestEntity>>
    @Query("DELETE FROM speed_tests") suspend fun clear()
}

@Database(entities = [SpeedTestEntity::class], version = 1, exportSchema = false)
abstract class AppDatabase : RoomDatabase() {
    abstract fun speedTestDao(): SpeedTestDao
    companion object {
        @Volatile private var INSTANCE: AppDatabase? = null
        fun getInstance(context: Context): AppDatabase = INSTANCE ?: synchronized(this) {
            Room.databaseBuilder(context.applicationContext, AppDatabase::class.java, "speed_db").build().also { INSTANCE = it }
        }
    }
}

// --- 2. NETWORK ENGINE ---
data class SpeedSnapshot(val downloadMbps: Double = 0.0, val uploadMbps: Double = 0.0, val pingMs: Double = 0.0, val jitterMs: Double = 0.0, val phase: String = "idle")

class SpeedTestEngine {
    private val client = OkHttpClient.Builder().connectTimeout(10, TimeUnit.SECONDS).readTimeout(30, TimeUnit.SECONDS).build()
    private val downloadUrls = listOf("https://speed.cloudflare.com/__down?bytes=25000000", "https://speed.cloudflare.com/__down?bytes=50000000")

    // ГЛАВНОЕ ИСПРАВЛЕНИЕ: flowOn(Dispatchers.IO) переносит всю работу в фон
    fun runFullTest(durationMs: Long = 10_000) = flow {
        emit(SpeedSnapshot(phase = "ping"))
        val pings = mutableListOf<Double>()
        repeat(5) {
            val start = System.nanoTime()
            try { 
                client.newCall(Request.Builder().url("https://speed.cloudflare.com/__down?bytes=0").head().build()).execute().use { } 
                pings.add((System.nanoTime() - start) / 1_000_000.0) 
            } catch (_: Exception) {}
            delay(100)
        }
        val avgPing = pings.average()
        val jitter = if (pings.size > 1) pings.zipWithNext { a, b -> kotlin.math.abs(a - b) }.average() else 0.0
        emit(SpeedSnapshot(pingMs = avgPing, jitterMs = jitter, phase = "ping"))

        emit(SpeedSnapshot(phase = "download"))
        var totalDown = 0L; val startDown = System.currentTimeMillis()
        coroutineScope {
            val jobs = (1..4).map { async { var local = 0L; while (System.currentTimeMillis() - startDown < durationMs) {
                try { client.newCall(Request.Builder().url(downloadUrls.random()).build()).execute().use { resp -> resp.body?.byteStream()?.use { input ->
                    val buf = ByteArray(16384); var r: Int; while (input.read(buf).also { r = it } != -1) local += r } } } catch (_: Exception) {}
            }; local } }
            jobs.forEach { totalDown += it.await() }
        }
        val downSpeed = if ((System.currentTimeMillis() - startDown) > 0) (totalDown * 8.0 / 1_000_000) / ((System.currentTimeMillis() - startDown) / 1000.0) else 0.0
        emit(SpeedSnapshot(downloadMbps = downSpeed, pingMs = avgPing, jitterMs = jitter, phase = "download"))

        emit(SpeedSnapshot(phase = "upload"))
        var totalUp = 0L; val startUp = System.currentTimeMillis(); val payload = ByteArray(64 * 1024)
        coroutineScope {
            val jobs = (1..4).map { async { var local = 0L; while (System.currentTimeMillis() - startUp < durationMs) {
                try { client.newCall(Request.Builder().url("https://speed.cloudflare.com/__up").post(payload.toRequestBody("application/octet-stream".toMediaType())).build()).execute().use { }; local += payload.size } catch (_: Exception) {}
            }; local } }
            jobs.forEach { totalUp += it.await() }
        }
        val upSpeed = if ((System.currentTimeMillis() - startUp) > 0) (totalUp * 8.0 / 1_000_000) / ((System.currentTimeMillis() - startUp) / 1000.0) else 0.0
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = upSpeed, pingMs = avgPing, jitterMs = jitter, phase = "done"))
    }.flowOn(Dispatchers.IO) // <--- ВОТ ОНО, ГЛАВНОЕ ИСПРАВЛЕНИЕ!
}

// --- 3. UPDATE CHECKER ---
data class UpdateInfo(val isNewer: Boolean, val newVersion: String, val changelog: String, val downloadUrl: String)

suspend fun checkForUpdate(): UpdateInfo? = withContext(Dispatchers.IO) {
    try {
        val client = OkHttpClient()
        val request = Request.Builder().url("https://api.github.com/repos/$GITHUB_REPO/releases/latest").build()
        val response = client.newCall(request).execute()
        if (!response.isSuccessful) return@withContext null
        
        val json = response.body?.string() ?: return@withContext null
        
        val tagRegex = """"tag_name"\s*:\s*"([^"]+)"""".toRegex()
        val bodyRegex = """"body"\s*:\s*"((?:[^"\\]|\\.)*)"""".toRegex()
        val assetRegex = """"browser_download_url"\s*:\s*"([^"]+\.apk)"""".toRegex()
        
        val newVersion = tagRegex.find(json)?.groupValues?.get(1)?.replace("v", "") ?: return@withContext null
        val changelogRaw = bodyRegex.find(json)?.groupValues?.get(1)?.replace("\\n", "\n")?.replace("\\\"", "\"") ?: "Нет описания"
        val downloadUrl = assetRegex.find(json)?.groupValues?.get(1) ?: return@withContext null
        
        val isNewer = compareVersions(newVersion, CURRENT_VERSION) > 0
        
        if (isNewer) UpdateInfo(true, newVersion, changelogRaw, downloadUrl) else null
    } catch (e: Exception) { null }
}

fun compareVersions(v1: String, v2: String): Int {
    val parts1 = v1.split(".").map { it.toIntOrNull() ?: 0 }
    val parts2 = v2.split(".").map { it.toIntOrNull() ?: 0 }
    for (i in 0 until maxOf(parts1.size, parts2.size)) {
        val p1 = parts1.getOrElse(i) { 0 }
        val p2 = parts2.getOrElse(i) { 0 }
        if (p1 != p2) return p1.compareTo(p2)
    }
    return 0
}

suspend fun downloadAndInstallApk(context: Context, url: String) = withContext(Dispatchers.IO) {
    try {
        val client = OkHttpClient()
        val request = Request.Builder().url(url).build()
        val response = client.newCall(request).execute()
        if (!response.isSuccessful) return@withContext
        
        val file = File(context.cacheDir, "NetPulse_Update.apk")
        FileOutputStream(file).use { output -> response.body?.byteStream()?.copyTo(output) }
        
        val uri = FileProvider.getUriForFile(context, "${context.packageName}.fileprovider", file)
        val intent = Intent(Intent.ACTION_VIEW).apply {
            setDataAndType(uri, "application/vnd.android.package-archive")
            flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION
        }
        context.startActivity(intent)
    } catch (e: Exception) { e.printStackTrace() }
}

// --- 4. VIEWMODEL ---
data class UiState(val snapshot: SpeedSnapshot = SpeedSnapshot(), val isRunning: Boolean = false, val history: List<SpeedTestEntity> = emptyList(), val updateInfo: UpdateInfo? = null)

class SpeedTestViewModel(context: Context) : ViewModel() {
    private val engine = SpeedTestEngine()
    private val dao = AppDatabase.getInstance(context).speedTestDao()
    private val _state = MutableStateFlow(UiState())
    val state: StateFlow<UiState> = _state.asStateFlow()
    private val appContext = context.applicationContext

    init { 
        viewModelScope.launch { 
            dao.getAll().collect { _state.value = _state.value.copy(history = it) }
            val update = checkForUpdate()
            _state.value = _state.value.copy(updateInfo = update)
        } 
    }
    
    fun startTest() {
        if (_state.value.isRunning) return
        _state.value = _state.value.copy(isRunning = true, snapshot = SpeedSnapshot())
        viewModelScope.launch {
            engine.runFullTest().collect { snap ->
                _state.value = _state.value.copy(snapshot = snap)
                if (snap.phase == "done") {
                    // ГЛАВНОЕ ИСПРАВЛЕНИЕ: Запись в БД строго в фоне
                    withContext(Dispatchers.IO) {
                        dao.insert(SpeedTestEntity(timestamp = System.currentTimeMillis(), downloadMbps = snap.downloadMbps, uploadMbps = snap.uploadMbps, pingMs = snap.pingMs, jitterMs = snap.jitterMs))
                    }
                    _state.value = _state.value.copy(isRunning = false)
                }
            }
        }
    }
    fun clearHistory() { viewModelScope.launch { dao.clear() } }
    fun dismissUpdate() { _state.value = _state.value.copy(updateInfo = null) }
    fun installUpdate() {
        val url = _state.value.updateInfo?.downloadUrl ?: return
        viewModelScope.launch { downloadAndInstallApk(appContext, url) }
    }
}

// --- 5. UI COMPONENTS ---
@Composable
fun NeonSpeedometer(speedMbps: Double, maxSpeed: Double = 500.0, modifier: Modifier = Modifier) {
    val targetFraction = (speedMbps / maxSpeed).coerceIn(0.0, 1.0).toFloat()
    val animatedFraction by animateFloatAsState(targetValue = targetFraction, animationSpec = tween(400), label = "speed")
    val color = when { animatedFraction < 0.3f -> Color(0xFF00E5FF); animatedFraction < 0.7f -> Color(0xFF7C4DFF); else -> Color(0xFFFF4081) }
    Box(modifier = modifier.size(360.dp), contentAlignment = Alignment.Center) {
        Canvas(modifier = Modifier.fillMaxSize()) {
            val strokeWidth = 24f; val radius = (size.minDimension - strokeWidth) / 2; val center = Offset(size.width / 2, size.height / 2)
            drawArc(color = Color.White.copy(alpha = 0.08f), startAngle = 135f, sweepAngle = 270f, useCenter = false, topLeft = Offset(center.x - radius, center.y - radius), size = androidx.compose.ui.geometry.Size(radius * 2, radius * 2), style = Stroke(width = strokeWidth, cap = StrokeCap.Round))
            drawArc(brush = Brush.sweepGradient(listOf(color, color.copy(alpha = 0.4f))), startAngle = 135f, sweepAngle = 270f * animatedFraction, useCenter = false, topLeft = Offset(center.x - radius, center.y - radius), size = androidx.compose.ui.geometry.Size(radius * 2, radius * 2), style = Stroke(width = strokeWidth, cap = StrokeCap.Round))
        }
        Column(horizontalAlignment = Alignment.CenterHorizontally) {
            Text(text = String.format("%.1f", speedMbps), fontSize = 72.sp, fontWeight = FontWeight.Bold, color = color)
            Text("Mbps", color = Color.White.copy(alpha = 0.6f), fontSize = 20.sp)
        }
    }
}

@Composable
fun UpdateDialog(updateInfo: UpdateInfo, onInstall: () -> Unit, onDismiss: () -> Unit) {
    Dialog(onDismissRequest = onDismiss, properties = DialogProperties(usePlatformDefaultWidth = false)) {
        Card(modifier = Modifier.width(700.dp).padding(16.dp), colors = CardDefaults.cardColors(containerColor = Color(0xFF141933))) {
            Column(modifier = Modifier.padding(32.dp)) {
                Text("🚀 Доступно обновление!", color = Color(0xFF00E5FF), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(12.dp))
                Text("Новая версия: ${updateInfo.newVersion}", color = Color.White, fontSize = 22.sp)
                Spacer(Modifier.height(20.dp))
                Text("Список изменений:", color = Color.White.copy(alpha = 0.7f), fontSize = 20.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(12.dp))
                Text(updateInfo.changelog, color = Color.White.copy(alpha = 0.9f), fontSize = 20.sp, lineHeight = 28.sp)
                Spacer(Modifier.height(32.dp))
                Row(horizontalArrangement = Arrangement.End, modifier = Modifier.fillMaxWidth()) {
                    Button(onClick = onDismiss, modifier = Modifier.size(width = 200.dp, height = 72.dp), colors = ButtonDefaults.buttonColors(containerColor = Color.Gray)) { Text("Позже", fontSize = 22.sp) }
                    Spacer(Modifier.width(20.dp))
                    Button(onClick = onInstall, modifier = Modifier.size(width = 220.dp, height = 72.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF00E5FF), contentColor = Color.Black)) { Text("Обновить", fontSize = 22.sp, fontWeight = FontWeight.Bold) }
                }
            }
        }
    }
}

@Composable
fun HomeScreen(state: UiState, onStartClick: () -> Unit, onAnalyticsClick: () -> Unit, onInstallUpdate: () -> Unit, onDismissUpdate: () -> Unit) {
    Box(modifier = Modifier.fillMaxSize().background(Brush.radialGradient(listOf(Color(0xFF1A1A2E), Color(0xFF0A0E27)))).padding(48.dp)) {
        Column(modifier = Modifier.fillMaxSize(), horizontalAlignment = Alignment.CenterHorizontally) {
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween, verticalAlignment = Alignment.CenterVertically) {
                Text("NET PULSE", style = MaterialTheme.typography.displayLarge, color = Color(0xFF00E5FF), fontWeight = FontWeight.Bold)
                Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.4f), fontSize = 18.sp)
            }
            Spacer(Modifier.height(16.dp))
            Text(when (state.snapshot.phase) { "ping" -> "Измеряем пинг..."; "download" -> "Тестируем загрузку..."; "upload" -> "Тестируем отдачу..."; "done" -> "Готово!"; else -> "Нажмите СТАРТ" }, color = Color.White.copy(alpha = 0.7f), fontSize = 24.sp)
            Spacer(Modifier.height(32.dp))
            NeonSpeedometer(speedMbps = state.snapshot.downloadMbps)
            Spacer(Modifier.height(24.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(24.dp)) {
                Button(onClick = onStartClick, enabled = !state.isRunning, modifier = Modifier.size(width = 240.dp, height = 80.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF00E5FF), contentColor = Color.Black, disabledContainerColor = Color.Gray)) { Text(if (state.isRunning) "ТЕСТ..." else "СТАРТ", fontSize = 24.sp) }
                Button(onClick = onAnalyticsClick, modifier = Modifier.size(width = 240.dp, height = 80.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF7C4DFF), contentColor = Color.White)) { Text("АНАЛИТИКА", fontSize = 24.sp) }
            }
            Spacer(Modifier.height(24.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(48.dp)) {
                Column(horizontalAlignment = Alignment.CenterHorizontally) { Text("UPLOAD", color = Color.White.copy(alpha = 0.5f), fontSize = 16.sp); Text(String.format("%.1f Mbps", state.snapshot.uploadMbps), color = Color.White, fontSize = 28.sp, fontWeight = FontWeight.Bold) }
                Column(horizontalAlignment = Alignment.CenterHorizontally) { Text("PING", color = Color.White.copy(alpha = 0.5f), fontSize = 16.sp); Text(String.format("%.0f ms", state.snapshot.pingMs), color = Color.White, fontSize = 28.sp, fontWeight = FontWeight.Bold) }
                Column(horizontalAlignment = Alignment.CenterHorizontally) { Text("JITTER", color = Color.White.copy(alpha = 0.5f), fontSize = 16.sp); Text(String.format("%.1f ms", state.snapshot.jitterMs), color = Color.White, fontSize = 28.sp, fontWeight = FontWeight.Bold) }
            }
        }
        
        if (state.updateInfo != null) {
            UpdateDialog(state.updateInfo, onInstall = onInstallUpdate, onDismiss = onDismissUpdate)
        }
    }
}

@Composable
fun AnalyticsScreen(history: List<SpeedTestEntity>, onBack: () -> Unit, onClear: () -> Unit) {
    val dateFormat = remember { SimpleDateFormat("dd.MM HH:mm", Locale.getDefault()) }
    Box(modifier = Modifier.fillMaxSize().background(Brush.radialGradient(listOf(Color(0xFF1A1A2E), Color(0xFF0A0E27)))).padding(48.dp)) {
        Column {
            Text("ИСТОРИЯ ТЕСТОВ", style = MaterialTheme.typography.displayMedium, color = Color(0xFF00E5FF))
            Spacer(Modifier.height(24.dp))
            if (history.isEmpty()) {
                Box(modifier = Modifier.fillMaxWidth().height(300.dp), contentAlignment = Alignment.Center) {
                    Text("История пуста. Запустите первый тест!", color = Color.White.copy(alpha = 0.5f), fontSize = 24.sp)
                }
            } else {
                LazyColumn(modifier = Modifier.fillMaxWidth().weight(1f), verticalArrangement = Arrangement.spacedBy(16.dp)) {
                    items(history) { test ->
                        Card(modifier = Modifier.fillMaxWidth(), colors = CardDefaults.cardColors(containerColor = Color.White.copy(alpha = 0.08f))) {
                            Row(modifier = Modifier.padding(24.dp).fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Column {
                                    Text(dateFormat.format(test.timestamp), color = Color.White.copy(alpha = 0.6f), fontSize = 16.sp)
                                    Spacer(Modifier.height(8.dp))
                                    Text("↓ ${String.format("%.1f", test.downloadMbps)} Mbps", color = Color(0xFF00E5FF), fontSize = 24.sp, fontWeight = FontWeight.Bold)
                                    Text("↑ ${String.format("%.1f", test.uploadMbps)} Mbps", color = Color(0xFF7C4DFF), fontSize = 18.sp)
                                }
                                Column(horizontalAlignment = Alignment.End) {
                                    Text("Ping: ${String.format("%.0f", test.pingMs)} ms", color = Color.White, fontSize = 18.sp)
                                    Text("Jitter: ${String.format("%.1f", test.jitterMs)} ms", color = Color.White.copy(alpha = 0.6f), fontSize = 16.sp)
                                }
                            }
                        }
                    }
                }
            }
            Spacer(Modifier.height(32.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(24.dp)) {
                Button(onClick = onBack, modifier = Modifier.size(width = 200.dp, height = 72.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF00E5FF), contentColor = Color.Black)) { Text("НАЗАД", fontSize = 22.sp) }
                Button(onClick = onClear, modifier = Modifier.size(width = 200.dp, height = 72.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFFFF4081), contentColor = Color.White)) { Text("ОЧИСТИТЬ", fontSize = 22.sp) }
            }
        }
    }
}

// --- 6. MAIN ACTIVITY ---
class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent {
            val context = LocalContext.current
            val viewModel: SpeedTestViewModel = viewModel(factory = object : androidx.lifecycle.ViewModelProvider.Factory {
                override fun <T : androidx.lifecycle.ViewModel> create(modelClass: Class<T>): T = SpeedTestViewModel(context) as T
            })
            val state by viewModel.state.collectAsState()
            val navController = rememberNavController()
            
            MaterialTheme(colorScheme = darkColorScheme(primary = Color(0xFF00E5FF), background = Color(0xFF0A0E27), surface = Color(0xFF141933), onBackground = Color.White, onSurface = Color.White)) {
                NavHost(navController, startDestination = "home") {
                    composable("home") { 
                        HomeScreen(state, viewModel::startTest, { navController.navigate("analytics") }, viewModel::installUpdate, viewModel::dismissUpdate) 
                    }
                    composable("analytics") { AnalyticsScreen(state.history, { navController.popBackStack() }, viewModel::clearHistory) }
                }
            }
        }
    }
}
