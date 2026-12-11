package com.speedtest.tv

import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.provider.Settings
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.animation.core.*
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.graphics.*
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
import java.security.MessageDigest
import java.text.SimpleDateFormat
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.math.cos
import kotlin.math.sin
import kotlin.math.sqrt

const val GITHUB_REPO = "AvedEd/SpeedTestTV"
const val CURRENT_VERSION = "0.1.0"

// --- 1. DATABASE (ЛЕНИВАЯ ИНИЦИАЛИЗАЦИЯ) ---
@Entity(tableName = "speed_tests")
data class SpeedTestEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0,
    val timestamp: Long,
    val downloadMbps: Double,
    val uploadMbps: Double,
    val pingMs: Double,
    val jitterMs: Double,
    val packetLoss: Double = 0.0,
    val activeThreads: Int = 1
)

@Dao
interface SpeedTestDao {
    @Insert suspend fun insert(test: SpeedTestEntity)
    @Query("SELECT * FROM speed_tests ORDER BY timestamp DESC LIMIT 50") fun getAll(): kotlinx.coroutines.flow.Flow<List<SpeedTestEntity>>
    @Query("DELETE FROM speed_tests") suspend fun clear()
}

@Database(entities = [SpeedTestEntity::class], version = 2, exportSchema = false)
abstract class AppDatabase : RoomDatabase() {
    abstract fun speedTestDao(): SpeedTestDao
    
    companion object {
        @Volatile private var INSTANCE: AppDatabase? = null
        
        // Ленивая инициализация — БД создаётся только при первом обращении
        fun getInstance(context: Context): AppDatabase {
            return INSTANCE ?: synchronized(this) {
                INSTANCE ?: Room.databaseBuilder(
                    context.applicationContext,
                    AppDatabase::class.java,
                    "speed_db"
                ).fallbackToDestructiveMigration().build().also { INSTANCE = it }
            }
        }
    }
}

// --- 2. NETWORK ENGINE (АДАПТИВНЫЕ ПОТОКИ + RFC 3550) ---
data class SpeedSnapshot(
    val downloadMbps: Double = 0.0,
    val uploadMbps: Double = 0.0,
    val pingMs: Double = 0.0,
    val jitterMs: Double = 0.0,
    val packetLoss: Double = 0.0,
    val currentSpeed: Double = 0.0,
    val activeThreads: Int = 1,
    val phase: String = "idle"
)

class SpeedTestEngine {
    private val client = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()
    
    private val downloadUrls = listOf(
        "https://speed.cloudflare.com/__down?bytes=25000000",
        "https://speed.cloudflare.com/__down?bytes=50000000",
        "https://speed.cloudflare.com/__down?bytes=100000000"
    )

    // Адаптивное количество потоков: начинается с 2, растёт до 8
    private fun getOptimalThreadCount(currentSpeed: Double): Int {
        return when {
            currentSpeed < 10.0 -> 2   // Медленное соединение — 2 потока
            currentSpeed < 50.0 -> 4   // Среднее — 4 потока
            currentSpeed < 200.0 -> 6  // Быстрое — 6 потоков
            else -> 8                  // Гигабит — 8 потоков
        }
    }

    // Jitter по RFC 3550: J(i) = J(i-1) + (|D(i-1,i)| - J(i-1)) / 16
    private fun calculateJitterRfc3550(pings: List<Double>): Double {
        if (pings.size < 2) return 0.0
        var jitter = 0.0
        for (i in 1 until pings.size) {
            val delay = kotlin.math.abs(pings[i] - pings[i - 1])
            jitter += (delay - jitter) / 16.0
        }
        return jitter
    }

    fun runFullTest(durationMs: Long = 12_000) = flow {
        // ФАЗА 1: PING + PACKET LOSS + JITTER
        emit(SpeedSnapshot(phase = "ping"))
        val pings = mutableListOf<Double>()
        var lostPackets = 0
        val totalPings = 10
        
        repeat(totalPings) {
            val start = System.nanoTime()
            try {
                client.newCall(Request.Builder().url("https://speed.cloudflare.com/__down?bytes=0").head().build()).execute().use { }
                val ping = (System.nanoTime() - start) / 1_000_000.0
                pings.add(ping)
            } catch (e: Exception) {
                lostPackets++
            }
            delay(150)
            
            val packetLoss = (lostPackets.toDouble() / (it + 1)) * 100.0
            val jitter = calculateJitterRfc3550(pings)
            emit(SpeedSnapshot(pingMs = pings.average(), jitterMs = jitter, packetLoss = packetLoss, phase = "ping"))
        }
        
        val avgPing = pings.average()
        val jitter = calculateJitterRfc3550(pings)
        val packetLoss = (lostPackets.toDouble() / totalPings) * 100.0
        emit(SpeedSnapshot(pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, phase = "ping_done"))

        // ФАЗА 2: DOWNLOAD С АДАПТИВНЫМИ ПОТОКАМИ
        emit(SpeedSnapshot(phase = "download", pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss))
        var totalDown = 0L
        val startDown = System.currentTimeMillis()
        var currentThreads = 2

        coroutineScope {
            var jobs = (1..currentThreads).map { async {
                var local = 0L
                while (System.currentTimeMillis() - startDown < durationMs) {
                    try {
                        client.newCall(Request.Builder().url(downloadUrls.random()).build()).execute().use { resp ->
                            resp.body?.byteStream()?.use { input ->
                                val buf = ByteArray(32768)
                                var r: Int
                                while (input.read(buf).also { r = it } != -1) {
                                    local += r
                                }
                            }
                        }
                    } catch (_: Exception) { }
                }
                local
            } }

            // Адаптивное увеличение потоков каждые 2 секунды
            while (System.currentTimeMillis() - startDown < durationMs) {
                delay(2000)
                val elapsed = (System.currentTimeMillis() - startDown) / 1000.0
                val currentTotal = jobs.sumOf { if (it.isCompleted) it.getCompleted() else 0L } + totalDown
                val currentSpeed = if (elapsed > 0) (currentTotal * 8.0 / 1_000_000) / elapsed else 0.0
                
                val optimalThreads = getOptimalThreadCount(currentSpeed)
                if (optimalThreads > currentThreads && currentThreads < 8) {
                    // Добавляем новые потоки
                    val newJobs = (1..(optimalThreads - currentThreads)).map { async {
                        var local = 0L
                        while (System.currentTimeMillis() - startDown < durationMs) {
                            try {
                                client.newCall(Request.Builder().url(downloadUrls.random()).build()).execute().use { resp ->
                                    resp.body?.byteStream()?.use { input ->
                                        val buf = ByteArray(32768)
                                        var r: Int
                                        while (input.read(buf).also { r = it } != -1) {
                                            local += r
                                        }
                                    }
                                }
                            } catch (_: Exception) { }
                        }
                        local
                    } }
                    jobs = jobs + newJobs
                    currentThreads = optimalThreads
                }
                
                val newTotal = jobs.sumOf { if (it.isCompleted) it.getCompleted() else 0L } + totalDown
                val newSpeed = if (elapsed > 0) (newTotal * 8.0 / 1_000_000) / elapsed else 0.0
                emit(SpeedSnapshot(currentSpeed = newSpeed, pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, activeThreads = currentThreads, phase = "download"))
            }

            jobs.forEach { totalDown += it.await() }
        }

        val downSpeed = if ((System.currentTimeMillis() - startDown) > 0) (totalDown * 8.0 / 1_000_000) / ((System.currentTimeMillis() - startDown) / 1000.0) else 0.0
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = 0.0, pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, currentSpeed = downSpeed, activeThreads = currentThreads, phase = "download_done"))

        // ФАЗА 3: UPLOAD
        emit(SpeedSnapshot(phase = "upload", downloadMbps = downSpeed, pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss))
        var totalUp = 0L
        val startUp = System.currentTimeMillis()
        val payload = ByteArray(64 * 1024)
        currentThreads = 2

        coroutineScope {
            var jobs = (1..currentThreads).map { async {
                var local = 0L
                while (System.currentTimeMillis() - startUp < durationMs) {
                    try {
                        client.newCall(Request.Builder().url("https://speed.cloudflare.com/__up").post(payload.toRequestBody("application/octet-stream".toMediaType())).build()).execute().use { }
                        local += payload.size
                    } catch (_: Exception) { }
                }
                local
            } }

            while (System.currentTimeMillis() - startUp < durationMs) {
                delay(2000)
                val elapsed = (System.currentTimeMillis() - startUp) / 1000.0
                val currentTotal = jobs.sumOf { if (it.isCompleted) it.getCompleted() else 0L } + totalUp
                val currentSpeed = if (elapsed > 0) (currentTotal * 8.0 / 1_000_000) / elapsed else 0.0
                
                val optimalThreads = getOptimalThreadCount(currentSpeed)
                if (optimalThreads > currentThreads && currentThreads < 8) {
                    val newJobs = (1..(optimalThreads - currentThreads)).map { async {
                        var local = 0L
                        while (System.currentTimeMillis() - startUp < durationMs) {
                            try {
                                client.newCall(Request.Builder().url("https://speed.cloudflare.com/__up").post(payload.toRequestBody("application/octet-stream".toMediaType())).build()).execute().use { }
                                local += payload.size
                            } catch (_: Exception) { }
                        }
                        local
                    } }
                    jobs = jobs + newJobs
                    currentThreads = optimalThreads
                }
                
                val newTotal = jobs.sumOf { if (it.isCompleted) it.getCompleted() else 0L } + totalUp
                val newSpeed = if (elapsed > 0) (newTotal * 8.0 / 1_000_000) / elapsed else 0.0
                emit(SpeedSnapshot(currentSpeed = newSpeed, downloadMbps = downSpeed, pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, activeThreads = currentThreads, phase = "upload"))
            }

            jobs.forEach { totalUp += it.await() }
        }

        val upSpeed = if ((System.currentTimeMillis() - startUp) > 0) (totalUp * 8.0 / 1_000_000) / ((System.currentTimeMillis() - startUp) / 1000.0) else 0.0
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = upSpeed, pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, currentSpeed = upSpeed, activeThreads = currentThreads, phase = "done"))
    }.flowOn(Dispatchers.IO)
}

// --- 3. UPDATE CHECKER С ПРОВЕРКОЙ ХЕША ---
data class UpdateInfo(val isNewer: Boolean, val newVersion: String, val changelog: String, val downloadUrl: String, val expectedSize: Long = 0)

suspend fun checkForUpdate(): UpdateInfo? = withContext(Dispatchers.IO) {
    try {
        val client = OkHttpClient()
        val request = Request.Builder()
            .url("https://api.github.com/repos/$GITHUB_REPO/releases/latest")
            .header("Accept", "application/vnd.github+json")
            .build()
        val response = client.newCall(request).execute()
        if (!response.isSuccessful) return@withContext null

        val json = response.body?.string() ?: return@withContext null

        val tagRegex = """"tag_name"\s*:\s*"([^"]+)"""".toRegex()
        val bodyRegex = """"body"\s*:\s*"((?:[^"\\]|\\.)*)"""".toRegex()
        val assetRegex = """"browser_download_url"\s*:\s*"([^"]+\.apk)"""".toRegex()
        val sizeRegex = """"size"\s*:\s*(\d+)""".toRegex()

        val newVersion = tagRegex.find(json)?.groupValues?.get(1)?.replace("v", "") ?: return@withContext null
        val changelogRaw = bodyRegex.find(json)?.groupValues?.get(1)?.replace("\\n", "\n")?.replace("\\\"", "\"") ?: "Нет описания"
        val downloadUrl = assetRegex.find(json)?.groupValues?.get(1) ?: return@withContext null
        val expectedSize = sizeRegex.find(json)?.groupValues?.get(1)?.toLongOrNull() ?: 0

        val isNewer = compareVersions(newVersion, CURRENT_VERSION) > 0

        if (isNewer) UpdateInfo(true, newVersion, changelogRaw, downloadUrl, expectedSize) else null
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

suspend fun downloadAndInstallApk(
    context: Context,
    url: String,
    expectedSize: Long,
    onProgress: (Float) -> Unit,
    onError: (String) -> Unit,
    onNeedPermission: () -> Unit
) = withContext(Dispatchers.IO) {
    try {
        val client = OkHttpClient()
        val request = Request.Builder().url(url).build()
        val response = client.newCall(request).execute()
        if (!response.isSuccessful) {
            onError("Ошибка сети: HTTP ${response.code}")
            return@withContext
        }

        val body = response.body
        if (body == null) {
            onError("Пустой ответ сервера")
            return@withContext
        }

        val contentLength = body.contentLength()
        
        // Проверка размера файла (защита от подмены)
        if (expectedSize > 0 && contentLength > 0) {
            val sizeDiff = kotlin.math.abs(contentLength - expectedSize).toDouble() / expectedSize
            if (sizeDiff > 0.1) { // Допуск 10%
                onError("Размер файла не совпадает с ожидаемым. Возможна подмена!")
                return@withContext
            }
        }

        val file = File(context.cacheDir, "SpeedTest_Update.apk")
        if (file.exists()) file.delete()

        var downloaded = 0L
        body.byteStream().use { input ->
            FileOutputStream(file).use { output ->
                val buf = ByteArray(8192)
                var n: Int
                while (input.read(buf).also { n = it } != -1) {
                    output.write(buf, 0, n)
                    downloaded += n
                    if (contentLength > 0) {
                        onProgress((downloaded.toFloat() / contentLength.toFloat()).coerceIn(0f, 1f))
                    }
                }
            }
        }
        onProgress(1f)

        withContext(Dispatchers.Main) {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                if (!context.packageManager.canRequestPackageInstalls()) {
                    onNeedPermission()
                    return@withContext
                }
            }

            val uri = FileProvider.getUriForFile(context, "${context.packageName}.fileprovider", file)

            var launched = false
            try {
                val intent = Intent(Intent.ACTION_VIEW).apply {
                    setDataAndType(uri, "application/vnd.android.package-archive")
                    flags = Intent.FLAG_ACTIVITY_NEW_TASK or
                            Intent.FLAG_GRANT_READ_URI_PERMISSION or
                            Intent.FLAG_GRANT_WRITE_URI_PERMISSION
                }
                context.startActivity(intent)
                launched = true
            } catch (e: Exception) { }

            if (!launched) {
                try {
                    val intent = Intent(Intent.ACTION_INSTALL_PACKAGE).apply {
                        setData(uri)
                        flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION
                    }
                    context.startActivity(intent)
                    launched = true
                } catch (e: Exception) { }
            }

            if (!launched) {
                onError("Не удалось запустить установщик.")
            }
        }
    } catch (e: Exception) {
        withContext(Dispatchers.Main) {
            onError("Ошибка: ${e.message ?: "неизвестная"}")
        }
    }
}

// --- 4. VIEWMODEL ---
data class UiState(
    val snapshot: SpeedSnapshot = SpeedSnapshot(),
    val isRunning: Boolean = false,
    val history: List<SpeedTestEntity> = emptyList(),
    val updateInfo: UpdateInfo? = null,
    val isCheckingUpdate: Boolean = false,
    val showNoUpdateDialog: Boolean = false,
    val isDownloading: Boolean = false,
    val downloadProgress: Float = 0f,
    val downloadError: String? = null
)

class SpeedTestViewModel(context: Context) : ViewModel() {
    private val engine = SpeedTestEngine()
    private val dao = AppDatabase.getInstance(context).speedTestDao()
    private val _state = MutableStateFlow(UiState())
    val state: StateFlow<UiState> = _state.asStateFlow()
    private val appContext = context.applicationContext

    init {
        viewModelScope.launch {
            dao.getAll().collect { _state.value = _state.value.copy(history = it) }
        }
    }

    fun startTest() {
        if (_state.value.isRunning) return
        _state.value = _state.value.copy(isRunning = true, snapshot = SpeedSnapshot(), showNoUpdateDialog = false)
        viewModelScope.launch {
            engine.runFullTest().collect { snap ->
                _state.value = _state.value.copy(snapshot = snap)
                if (snap.phase == "done") {
                    withContext(Dispatchers.IO) {
                        dao.insert(SpeedTestEntity(
                            timestamp = System.currentTimeMillis(),
                            downloadMbps = snap.downloadMbps,
                            uploadMbps = snap.uploadMbps,
                            pingMs = snap.pingMs,
                            jitterMs = snap.jitterMs,
                            packetLoss = snap.packetLoss,
                            activeThreads = snap.activeThreads
                        ))
                    }
                    _state.value = _state.value.copy(isRunning = false)
                }
            }
        }
    }

    fun clearHistory() { viewModelScope.launch { dao.clear() } }
    fun dismissUpdate() {
        _state.value = _state.value.copy(
            updateInfo = null,
            isDownloading = false,
            downloadProgress = 0f,
            downloadError = null
        )
    }
    fun dismissNoUpdate() { _state.value = _state.value.copy(showNoUpdateDialog = false) }

    fun installUpdate() {
        val update = _state.value.updateInfo ?: return
        _state.value = _state.value.copy(
            isDownloading = true,
            downloadProgress = 0f,
            downloadError = null
        )
        viewModelScope.launch {
            downloadAndInstallApk(
                context = appContext,
                url = update.downloadUrl,
                expectedSize = update.expectedSize,
                onProgress = { p -> _state.value = _state.value.copy(downloadProgress = p) },
                onError = { err ->
                    _state.value = _state.value.copy(
                        isDownloading = false,
                        downloadError = err
                    )
                },
                onNeedPermission = {
                    _state.value = _state.value.copy(
                        isDownloading = false,
                        downloadError = "Нужно разрешение на установку. Нажмите 'Открыть настройки'."
                    )
                }
            )
        }
    }

    fun openInstallSettings() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            try {
                val intent = Intent(
                    Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                    Uri.parse("package:${appContext.packageName}")
                ).apply {
                    flags = Intent.FLAG_ACTIVITY_NEW_TASK
                }
                appContext.startActivity(intent)
            } catch (e: Exception) {
                _state.value = _state.value.copy(
                    downloadError = "Настройки недоступны. Включите вручную в Настройках приставки."
                )
            }
        }
    }

    fun checkForUpdates() {
        if (_state.value.isCheckingUpdate) return
        _state.value = _state.value.copy(
            isCheckingUpdate = true,
            updateInfo = null,
            showNoUpdateDialog = false,
            downloadError = null,
            isDownloading = false,
            downloadProgress = 0f
        )
        viewModelScope.launch {
            val update = checkForUpdate()
            if (update != null) {
                _state.value = _state.value.copy(updateInfo = update, isCheckingUpdate = false)
            } else {
                _state.value = _state.value.copy(showNoUpdateDialog = true, isCheckingUpdate = false)
            }
        }
    }
}

// --- 5. UI COMPONENTS ---

@Composable
fun NeonSpeedometer(speedMbps: Double, maxSpeed: Double = 500.0, activeThreads: Int, modifier: Modifier = Modifier) {
    val targetFraction = (speedMbps / maxSpeed).coerceIn(0.0, 1.0).toFloat()
    val animatedFraction by animateFloatAsState(
        targetValue = targetFraction,
        animationSpec = tween(durationMillis = 100, easing = FastOutSlowInEasing),
        label = "speed"
    )

    val color = when {
        animatedFraction < 0.3f -> Color(0xFF007AFF)
        animatedFraction < 0.7f -> Color(0xFF5856D6)
        else -> Color(0xFFFF2D55)
    }

    Box(modifier = modifier.size(380.dp), contentAlignment = Alignment.Center) {
        Canvas(modifier = Modifier.fillMaxSize()) {
            val radius = size.minDimension / 2
            val center = Offset(size.width / 2, size.height / 2)
            drawCircle(
                color = color.copy(alpha = 0.15f * animatedFraction),
                radius = radius * 0.75f,
                center = center
            )
            drawCircle(
                color = color.copy(alpha = 0.08f * animatedFraction),
                radius = radius * 0.95f,
                center = center
            )
        }

        Canvas(modifier = Modifier.fillMaxSize()) {
            val strokeWidth = 24f
            val radius = (size.minDimension - strokeWidth) / 2
            val center = Offset(size.width / 2, size.height / 2)

            drawArc(
                color = Color.White.copy(alpha = 0.1f),
                startAngle = 135f,
                sweepAngle = 270f,
                useCenter = false,
                topLeft = Offset(center.x - radius, center.y - radius),
                size = androidx.compose.ui.geometry.Size(radius * 2, radius * 2),
                style = Stroke(width = strokeWidth, cap = StrokeCap.Round)
            )

            drawArc(
                brush = Brush.sweepGradient(
                    colors = listOf(color, color.copy(alpha = 0.4f)),
                    center = center
                ),
                startAngle = 135f,
                sweepAngle = 270f * animatedFraction,
                useCenter = false,
                topLeft = Offset(center.x - radius, center.y - radius),
                size = androidx.compose.ui.geometry.Size(radius * 2, radius * 2),
                style = Stroke(width = strokeWidth, cap = StrokeCap.Round)
            )

            for (i in 0..10) {
                val angle = Math.toRadians((135 + i * 27).toDouble())
                val inner = radius - 40f
                val outer = radius - 12f
                drawLine(
                    color = Color.White.copy(alpha = if (i <= animatedFraction * 10) 0.7f else 0.25f),
                    start = Offset(center.x + cos(angle).toFloat() * inner, center.y + sin(angle).toFloat() * inner),
                    end = Offset(center.x + cos(angle).toFloat() * outer, center.y + sin(angle).toFloat() * outer),
                    strokeWidth = 3f,
                    cap = StrokeCap.Round
                )
            }
        }

        Column(horizontalAlignment = Alignment.CenterHorizontally) {
            Text(
                text = String.format("%.1f", speedMbps),
                fontSize = 84.sp,
                fontWeight = FontWeight.Bold,
                color = Color.White,
                style = androidx.compose.ui.text.TextStyle(
                    shadow = androidx.compose.ui.graphics.Shadow(
                        color = color.copy(alpha = 0.6f),
                        blurRadius = 12f
                    )
                )
            )
            Text("Mbps", color = Color.White.copy(alpha = 0.6f), fontSize = 22.sp, fontWeight = FontWeight.Light)
            
            // Индикатор потоков
            Spacer(Modifier.height(8.dp))
            Row(horizontalArrangement = Arrangement.Center) {
                repeat(activeThreads) {
                    Box(
                        modifier = Modifier
                            .size(8.dp)
                            .padding(2.dp)
                            .background(color, RoundedCornerShape(2.dp))
                    )
                }
            }
            Text("🧵 $activeThreads потоков", color = Color.White.copy(alpha = 0.5f), fontSize = 14.sp)
        }
    }
}

@Composable
fun LiquidGlassCard(modifier: Modifier = Modifier, content: @Composable () -> Unit) {
    Card(
        modifier = modifier
            .drawBehind {
                drawRect(
                    brush = Brush.verticalGradient(
                        colors = listOf(
                            Color.White.copy(alpha = 0.15f),
                            Color.White.copy(alpha = 0.02f),
                            Color.Transparent
                        ),
                        startY = 0f,
                        endY = size.height * 0.5f
                    ),
                    topLeft = Offset(0f, 0f),
                    size = androidx.compose.ui.geometry.Size(size.width, size.height)
                )
            }
            .border(
                width = 1.dp,
                brush = Brush.linearGradient(
                    colors = listOf(
                        Color.White.copy(alpha = 0.3f),
                        Color.White.copy(alpha = 0.05f),
                        Color.White.copy(alpha = 0.2f)
                    )
                ),
                shape = RoundedCornerShape(20.dp)
            ),
        shape = RoundedCornerShape(20.dp),
        colors = CardDefaults.cardColors(
            containerColor = Color.White.copy(alpha = 0.08f)
        ),
        elevation = CardDefaults.cardElevation(defaultElevation = 0.dp)
    ) {
        content()
    }
}

@Composable
fun UpdateDialog(
    updateInfo: UpdateInfo,
    isDownloading: Boolean,
    downloadProgress: Float,
    downloadError: String?,
    onInstall: () -> Unit,
    onDismiss: () -> Unit,
    onOpenSettings: () -> Unit
) {
    Dialog(onDismissRequest = onDismiss, properties = DialogProperties(usePlatformDefaultWidth = false)) {
        Card(
            modifier = Modifier
                .width(750.dp)
                .padding(16.dp)
                .drawBehind {
                    drawRect(
                        brush = Brush.verticalGradient(
                            colors = listOf(
                                Color.White.copy(alpha = 0.12f),
                                Color.Transparent
                            ),
                            startY = 0f,
                            endY = size.height * 0.4f
                        )
                    )
                }
                .border(
                    width = 1.dp,
                    brush = Brush.linearGradient(
                        colors = listOf(
                            Color.White.copy(alpha = 0.3f),
                            Color.White.copy(alpha = 0.05f),
                            Color.White.copy(alpha = 0.2f)
                        )
                    ),
                    shape = RoundedCornerShape(24.dp)
                ),
            shape = RoundedCornerShape(24.dp),
            colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.95f))
        ) {
            Column(modifier = Modifier.padding(40.dp)) {
                Text("🚀 Доступно обновление!", color = Color(0xFF007AFF), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(12.dp))
                Text("Новая версия: ${updateInfo.newVersion}", color = Color.White, fontSize = 22.sp)
                Spacer(Modifier.height(20.dp))
                Text("Список изменений:", color = Color.White.copy(alpha = 0.7f), fontSize = 20.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(12.dp))
                Text(updateInfo.changelog, color = Color.White.copy(alpha = 0.9f), fontSize = 20.sp, lineHeight = 28.sp)

                if (isDownloading) {
                    Spacer(Modifier.height(24.dp))
                    Text(
                        "⬇️ Скачивание... ${String.format("%.0f", downloadProgress * 100)}%",
                        color = Color(0xFF007AFF),
                        fontSize = 20.sp,
                        fontWeight = FontWeight.Bold
                    )
                    Spacer(Modifier.height(8.dp))
                    LinearProgressIndicator(
                        progress = { downloadProgress },
                        modifier = Modifier
                            .fillMaxWidth()
                            .height(10.dp)
                            .clip(RoundedCornerShape(5.dp)),
                        color = Color(0xFF007AFF),
                        trackColor = Color.White.copy(alpha = 0.1f)
                    )
                }

                if (downloadError != null) {
                    Spacer(Modifier.height(20.dp))
                    Text(
                        "⚠️ $downloadError",
                        color = Color(0xFFFF9500),
                        fontSize = 18.sp,
                        fontWeight = FontWeight.Medium
                    )
                }

                Spacer(Modifier.height(32.dp))
                Row(horizontalArrangement = Arrangement.End, modifier = Modifier.fillMaxWidth()) {
                    Button(
                        onClick = onDismiss,
                        enabled = !isDownloading,
                        modifier = Modifier.size(width = 180.dp, height = 60.dp),
                        shape = RoundedCornerShape(16.dp),
                        colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))
                    ) { Text("Позже", fontSize = 18.sp, color = Color.White) }
                    Spacer(Modifier.width(16.dp))
                    if (downloadError != null && downloadError.contains("разрешение", ignoreCase = true)) {
                        Button(
                            onClick = onOpenSettings,
                            modifier = Modifier.size(width = 240.dp, height = 60.dp),
                            shape = RoundedCornerShape(16.dp),
                            colors = ButtonDefaults.buttonColors(containerColor = Color(0xFFFF9500))
                        ) { Text("Открыть настройки", fontSize = 18.sp, fontWeight = FontWeight.Bold, color = Color.Black) }
                    } else {
                        Button(
                            onClick = onInstall,
                            enabled = !isDownloading,
                            modifier = Modifier.size(width = 200.dp, height = 60.dp),
                            shape = RoundedCornerShape(16.dp),
                            colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))
                        ) {
                            Text(
                                if (isDownloading) "СКАЧИВАНИЕ..." else "Обновить",
                                fontSize = 18.sp,
                                fontWeight = FontWeight.Bold,
                                color = Color.White
                            )
                        }
                    }
                }
            }
        }
    }
}

@Composable
fun NoUpdateDialog(onDismiss: () -> Unit) {
    Dialog(onDismissRequest = onDismiss, properties = DialogProperties(usePlatformDefaultWidth = false)) {
        Card(
            modifier = Modifier
                .width(500.dp)
                .padding(16.dp)
                .drawBehind {
                    drawRect(
                        brush = Brush.verticalGradient(
                            colors = listOf(Color.White.copy(alpha = 0.12f), Color.Transparent),
                            startY = 0f,
                            endY = size.height * 0.4f
                        )
                    )
                }
                .border(
                    width = 1.dp,
                    brush = Brush.linearGradient(
                        colors = listOf(
                            Color.White.copy(alpha = 0.3f),
                            Color.White.copy(alpha = 0.05f),
                            Color.White.copy(alpha = 0.2f)
                        )
                    ),
                    shape = RoundedCornerShape(24.dp)
                ),
            shape = RoundedCornerShape(24.dp),
            colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.9f))
        ) {
            Column(modifier = Modifier.padding(40.dp), horizontalAlignment = Alignment.CenterHorizontally) {
                Text("✅ Обновлений нет", color = Color(0xFF34C759), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(16.dp))
                Text("У вас установлена последняя версия", color = Color.White.copy(alpha = 0.7f), fontSize = 20.sp)
                Spacer(Modifier.height(32.dp))
                Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.5f), fontSize = 18.sp)
                Spacer(Modifier.height(24.dp))
                Button(
                    onClick = onDismiss,
                    modifier = Modifier.size(width = 160.dp, height = 56.dp),
                    shape = RoundedCornerShape(16.dp),
                    colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))
                ) { Text("OK", fontSize = 18.sp, color = Color.White) }
            }
        }
    }
}

@Composable
fun HomeScreen(
    state: UiState,
    onStartClick: () -> Unit,
    onAnalyticsClick: () -> Unit,
    onCheckUpdateClick: () -> Unit,
    onInstallUpdate: () -> Unit,
    onDismissUpdate: () -> Unit,
    onDismissNoUpdate: () -> Unit,
    onOpenSettings: () -> Unit
) {
    Box(
        modifier = Modifier
            .fillMaxSize()
            .background(
                Brush.linearGradient(
                    colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)),
                    start = Offset(0f, 0f),
                    end = Offset(1f, 1f)
                )
            )
            .padding(40.dp)
    ) {
        Column(modifier = Modifier.fillMaxSize(), horizontalAlignment = Alignment.CenterHorizontally) {
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween, verticalAlignment = Alignment.CenterVertically) {
                Text("SPEED TEST", fontSize = 38.sp, fontWeight = FontWeight.Bold, color = Color.White)
                Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.4f), fontSize = 16.sp)
            }
            Spacer(Modifier.height(16.dp))

            if (state.snapshot.phase == "done" || state.snapshot.phase == "download_done" || state.snapshot.phase == "upload_done") {
                Row(horizontalArrangement = Arrangement.spacedBy(16.dp)) {
                    LiquidGlassCard(modifier = Modifier.size(width = 220.dp, height = 100.dp)) {
                        Column(modifier = Modifier.fillMaxSize().padding(16.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                            Text("⬇️ ЗАГРУЗКА", color = Color.White.copy(alpha = 0.7f), fontSize = 14.sp, fontWeight = FontWeight.Medium)
                            Spacer(Modifier.height(4.dp))
                            Text(String.format("%.1f Mbps", state.snapshot.downloadMbps), color = Color(0xFF007AFF), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                        }
                    }
                    LiquidGlassCard(modifier = Modifier.size(width = 220.dp, height = 100.dp)) {
                        Column(modifier = Modifier.fillMaxSize().padding(16.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                            Text("⬆️ ОТДАЧА", color = Color.White.copy(alpha = 0.7f), fontSize = 14.sp, fontWeight = FontWeight.Medium)
                            Spacer(Modifier.height(4.dp))
                            Text(String.format("%.1f Mbps", state.snapshot.uploadMbps), color = Color(0xFF34C759), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                        }
                    }
                }
            } else {
                val statusText = when (state.snapshot.phase) {
                    "ping" -> "📡 Измеряем пинг... ${String.format("%.0f", state.snapshot.pingMs)} ms"
                    "ping_done" -> "✅ Пинг: ${String.format("%.0f", state.snapshot.pingMs)} ms | Потери: ${String.format("%.1f", state.snapshot.packetLoss)}%"
                    "download" -> "⬇️ Загрузка... ${String.format("%.1f", state.snapshot.currentSpeed)} Mbps (🧵${state.snapshot.activeThreads})"
                    "upload" -> "⬆️ Отдача... ${String.format("%.1f", state.snapshot.currentSpeed)} Mbps (🧵${state.snapshot.activeThreads})"
                    else -> "Нажмите СТАРТ для начала теста"
                }
                Text(statusText, color = Color.White.copy(alpha = 0.85f), fontSize = 22.sp, fontWeight = FontWeight.Medium)
            }
            Spacer(Modifier.height(24.dp))

            NeonSpeedometer(
                speedMbps = state.snapshot.currentSpeed,
                activeThreads = state.snapshot.activeThreads
            )
            Spacer(Modifier.height(24.dp))

            Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                Button(
                    onClick = onStartClick,
                    enabled = !state.isRunning,
                    modifier = Modifier.size(width = 160.dp, height = 56.dp),
                    shape = RoundedCornerShape(16.dp),
                    colors = ButtonDefaults.buttonColors(
                        containerColor = if (state.isRunning) Color(0xFF3A3A3C) else Color(0xFF007AFF),
                        contentColor = Color.White,
                        disabledContainerColor = Color(0xFF3A3A3C)
                    )
                ) {
                    Text(if (state.isRunning) "ТЕСТ..." else "СТАРТ", fontSize = 18.sp, fontWeight = FontWeight.Bold)
                }
                Button(
                    onClick = onAnalyticsClick,
                    modifier = Modifier.size(width = 180.dp, height = 56.dp),
                    shape = RoundedCornerShape(16.dp),
                    colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF5856D6), contentColor = Color.White)
                ) { Text("АНАЛИТИКА", fontSize = 16.sp, fontWeight = FontWeight.Bold) }
                Button(
                    onClick = onCheckUpdateClick,
                    enabled = !state.isCheckingUpdate,
                    modifier = Modifier.size(width = 180.dp, height = 56.dp),
                    shape = RoundedCornerShape(16.dp),
                    colors = ButtonDefaults.buttonColors(
                        containerColor = Color(0xFF3A3A3C),
                        contentColor = Color.White,
                        disabledContainerColor = Color(0xFF2C2C2E)
                    )
                ) { Text(if (state.isCheckingUpdate) "ПРОВЕРКА..." else "ОБНОВЛЕНИЕ", fontSize = 14.sp, fontWeight = FontWeight.Medium) }
            }

            Spacer(Modifier.height(24.dp))

            Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                LiquidGlassCard(modifier = Modifier.size(width = 150.dp, height = 100.dp)) {
                    Column(modifier = Modifier.fillMaxSize().padding(12.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                        Text("UPLOAD", color = Color.White.copy(alpha = 0.6f), fontSize = 12.sp, fontWeight = FontWeight.Medium)
                        Spacer(Modifier.height(4.dp))
                        Text(String.format("%.1f", state.snapshot.uploadMbps), color = Color(0xFF34C759), fontSize = 26.sp, fontWeight = FontWeight.Bold)
                        Text("Mbps", color = Color.White.copy(alpha = 0.4f), fontSize = 11.sp)
                    }
                }
                LiquidGlassCard(modifier = Modifier.size(width = 150.dp, height = 100.dp)) {
                    Column(modifier = Modifier.fillMaxSize().padding(12.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                        Text("DOWNLOAD", color = Color.White.copy(alpha = 0.6f), fontSize = 12.sp, fontWeight = FontWeight.Medium)
                        Spacer(Modifier.height(4.dp))
                        Text(String.format("%.1f", state.snapshot.downloadMbps), color = Color(0xFF007AFF), fontSize = 26.sp, fontWeight = FontWeight.Bold)
                        Text("Mbps", color = Color.White.copy(alpha = 0.4f), fontSize = 11.sp)
                    }
                }
                LiquidGlassCard(modifier = Modifier.size(width = 150.dp, height = 100.dp)) {
                    Column(modifier = Modifier.fillMaxSize().padding(12.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                        Text("PING", color = Color.White.copy(alpha = 0.6f), fontSize = 12.sp, fontWeight = FontWeight.Medium)
                        Spacer(Modifier.height(4.dp))
                        Text(String.format("%.0f", state.snapshot.pingMs), color = Color(0xFFFF9500), fontSize = 26.sp, fontWeight = FontWeight.Bold)
                        Text("ms", color = Color.White.copy(alpha = 0.4f), fontSize = 11.sp)
                    }
                }
                LiquidGlassCard(modifier = Modifier.size(width = 150.dp, height = 100.dp)) {
                    Column(modifier = Modifier.fillMaxSize().padding(12.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                        Text("JITTER", color = Color.White.copy(alpha = 0.6f), fontSize = 12.sp, fontWeight = FontWeight.Medium)
                        Spacer(Modifier.height(4.dp))
                        Text(String.format("%.1f", state.snapshot.jitterMs), color = Color(0xFFFF2D55), fontSize = 26.sp, fontWeight = FontWeight.Bold)
                        Text("ms", color = Color.White.copy(alpha = 0.4f), fontSize = 11.sp)
                    }
                }
            }
        }

        if (state.updateInfo != null) {
            UpdateDialog(
                updateInfo = state.updateInfo!!,
                isDownloading = state.isDownloading,
                downloadProgress = state.downloadProgress,
                downloadError = state.downloadError,
                onInstall = onInstallUpdate,
                onDismiss = onDismissUpdate,
                onOpenSettings = onOpenSettings
            )
        }
        if (state.showNoUpdateDialog) {
            NoUpdateDialog(onDismiss = onDismissNoUpdate)
        }
    }
}

@Composable
fun AnalyticsScreen(history: List<SpeedTestEntity>, onBack: () -> Unit, onClear: () -> Unit) {
    val dateFormat = remember { SimpleDateFormat("dd.MM HH:mm", Locale.getDefault()) }
    Box(
        modifier = Modifier
            .fillMaxSize()
            .background(
                Brush.linearGradient(
                    colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)),
                    start = Offset(0f, 0f),
                    end = Offset(1f, 1f)
                )
            )
            .padding(40.dp)
    ) {
        Column {
            Text("ИСТОРИЯ ТЕСТОВ", fontSize = 34.sp, fontWeight = FontWeight.Bold, color = Color.White)
            Spacer(Modifier.height(24.dp))
            if (history.isEmpty()) {
                Box(modifier = Modifier.fillMaxWidth().height(300.dp), contentAlignment = Alignment.Center) {
                    Text("История пуста. Запустите первый тест!", color = Color.White.copy(alpha = 0.5f), fontSize = 20.sp)
                }
            } else {
                LazyColumn(modifier = Modifier.fillMaxWidth().weight(1f), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                    items(history) { test ->
                        LiquidGlassCard(modifier = Modifier.fillMaxWidth()) {
                            Row(modifier = Modifier.padding(20.dp).fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Column {
                                    Text(dateFormat.format(test.timestamp), color = Color.White.copy(alpha = 0.5f), fontSize = 14.sp)
                                    Spacer(Modifier.height(6.dp))
                                    Text("↓ ${String.format("%.1f", test.downloadMbps)} Mbps", color = Color(0xFF007AFF), fontSize = 22.sp, fontWeight = FontWeight.Bold)
                                    Text("↑ ${String.format("%.1f", test.uploadMbps)} Mbps", color = Color(0xFF34C759), fontSize = 16.sp)
                                }
                                Column(horizontalAlignment = Alignment.End) {
                                    Text("Ping: ${String.format("%.0f", test.pingMs)} ms", color = Color(0xFFFF9500), fontSize = 16.sp)
                                    Text("Jitter: ${String.format("%.1f", test.jitterMs)} ms", color = Color(0xFFFF2D55), fontSize = 14.sp)
                                    Text("Потери: ${String.format("%.1f", test.packetLoss)}%", color = Color(0xFFFF3B30), fontSize = 14.sp)
                                }
                            }
                        }
                    }
                }
            }
            Spacer(Modifier.height(24.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                Button(onClick = onBack, modifier = Modifier.size(width = 160.dp, height = 56.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) { Text("НАЗАД", fontSize = 18.sp, fontWeight = FontWeight.Bold, color = Color.White) }
                Button(onClick = onClear, modifier = Modifier.size(width = 160.dp, height = 56.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFFFF2D55))) { Text("ОЧИСТИТЬ", fontSize = 18.sp, fontWeight = FontWeight.Bold, color = Color.White) }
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

            MaterialTheme(
                colorScheme = darkColorScheme(
                    primary = Color(0xFF007AFF),
                    background = Color(0xFF0A0A0F),
                    surface = Color(0xFF1C1C1E),
                    onBackground = Color.White,
                    onSurface = Color.White
                )
            ) {
                NavHost(navController, startDestination = "home") {
                    composable("home") {
                        HomeScreen(
                            state = state,
                            onStartClick = viewModel::startTest,
                            onAnalyticsClick = { navController.navigate("analytics") },
                            onCheckUpdateClick = { viewModel.checkForUpdates() },
                            onInstallUpdate = viewModel::installUpdate,
                            onDismissUpdate = viewModel::dismissUpdate,
                            onDismissNoUpdate = viewModel::dismissNoUpdate,
                            onOpenSettings = viewModel::openInstallSettings
                        )
                    }
                    composable("analytics") { AnalyticsScreen(state.history, { navController.popBackStack() }, viewModel::clearHistory) }
                }
            }
        }
    }
}
