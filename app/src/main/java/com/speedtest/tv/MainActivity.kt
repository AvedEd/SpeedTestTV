package com.speedtest.tv

import android.content.Context
import android.content.Intent
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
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
import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase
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
import org.json.JSONObject
import java.io.File
import java.io.FileOutputStream
import java.text.SimpleDateFormat
import java.util.*
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.cos
import kotlin.math.sin
import kotlin.math.sqrt

const val GITHUB_REPO = "AvedEd/SpeedTestTV"
const val CURRENT_VERSION = "0.2.1"

// --- 1. DATABASE С MIGRATION (пункт 11) ---
@Entity(tableName = "speed_tests")
data class SpeedTestEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0,
    val timestamp: Long,
    val downloadMbps: Double,
    val uploadMbps: Double,
    val pingMs: Double,
    val jitterMs: Double,
    val packetLoss: Double = 0.0,
    val activeThreads: Int = 1,
    val serverColo: String = "AUTO"
)

@Dao
interface SpeedTestDao {
    @Insert suspend fun insert(test: SpeedTestEntity)
    @Query("SELECT * FROM speed_tests ORDER BY timestamp DESC LIMIT 50") fun getAll(): kotlinx.coroutines.flow.Flow<List<SpeedTestEntity>>
    @Query("DELETE FROM speed_tests") suspend fun clear()
}

@Database(entities = [SpeedTestEntity::class], version = 3, exportSchema = false)
abstract class AppDatabase : RoomDatabase() {
    abstract fun speedTestDao(): SpeedTestDao
    companion object {
        @Volatile private var INSTANCE: AppDatabase? = null
        
        // Migration 2→3: добавляем serverColo со значением по умолчанию
        val MIGRATION_2_3 = object : Migration(2, 3) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE speed_tests ADD COLUMN serverColo TEXT NOT NULL DEFAULT 'AUTO'")
            }
        }
        
        fun getInstance(context: Context): AppDatabase {
            return INSTANCE ?: synchronized(this) {
                INSTANCE ?: Room.databaseBuilder(
                    context.applicationContext, AppDatabase::class.java, "speed_db"
                )
                .addMigrations(MIGRATION_2_3)
                .build().also { INSTANCE = it }
            }
        }
    }
}

// --- 2. NETWORK ENGINE (пункты 1, 2, 6, 7, 8, 9) ---
data class SpeedSnapshot(
    val downloadMbps: Double = 0.0,
    val uploadMbps: Double = 0.0,
    val pingMs: Double = 0.0,
    val jitterMs: Double = 0.0,
    val packetLoss: Double = 0.0,
    val currentSpeed: Double = 0.0,
    val activeThreads: Int = 1,
    val serverColo: String = "AUTO",
    val phase: String = "idle"
)

data class DiagnosticResult(
    val dnsTimes: Map<String, Double> = emptyMap(),
    val avgDns: Double = 0.0,
    val packetLossDetailed: Double = 0.0,
    val totalPings: Int = 0,
    val lostPings: Int = 0,
    val connectionType: String = "Unknown",
    val serverColo: String = "Unknown"
)

class SpeedTestEngine(private val appContext: Context) {
    private val client = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()
    
    private val downloadUrls = listOf(
        "https://speed.cloudflare.com/__down?bytes=25000000",
        "https://speed.cloudflare.com/__down?bytes=50000000",
        "https://speed.cloudflare.com/__down?bytes=100000000"
    )

    private fun getOptimalThreadCount(currentSpeed: Double): Int {
        return when {
            currentSpeed < 10.0 -> 2
            currentSpeed < 50.0 -> 4
            currentSpeed < 200.0 -> 6
            else -> 8
        }
    }

    // Пункт 7: Jitter по RFC 3550 + стандартное отклонение для сравнения
    private fun calculateJitter(pings: List<Double>): Pair<Double, Double> {
        if (pings.size < 2) return Pair(0.0, 0.0)
        
        // RFC 3550 (сглаженный)
        var jitterRfc = 0.0
        for (i in 1 until pings.size) {
            val delay = kotlin.math.abs(pings[i] - pings[i - 1])
            jitterRfc += (delay - jitterRfc) / 16.0
        }
        
        // Стандартное отклонение (как у Ookla/Speedtest.net)
        val mean = pings.average()
        val variance = pings.map { (it - mean) * (it - mean) }.average()
        val stdDev = sqrt(variance)
        
        return Pair(jitterRfc, stdDev)
    }

    // Пункт 1: реальное определение типа соединения
    private fun detectConnectionType(): String {
        return try {
            val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
            val network = cm?.activeNetwork ?: return "Нет соединения"
            val caps = cm.getNetworkCapabilities(network) ?: return "Неизвестно"
            when {
                caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) -> "Wi-Fi"
                caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET) -> "Ethernet"
                caps.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) -> "Мобильная сеть"
                caps.hasTransport(NetworkCapabilities.TRANSPORT_VPN) -> "VPN"
                else -> "Другое"
            }
        } catch (e: Exception) { "Неизвестно" }
    }

    suspend fun detectServerColo(): String = withContext(Dispatchers.IO) {
        try {
            val response = client.newCall(
                Request.Builder().url("https://speed.cloudflare.com/cdn-cgi/trace").build()
            ).execute()
            val body = response.body?.string() ?: return@withContext "UNKNOWN"
            val coloMatch = Regex("colo=([A-Z]+)").find(body)
            coloMatch?.groupValues?.get(1) ?: "UNKNOWN"
        } catch (e: Exception) { "UNKNOWN" }
    }

    suspend fun runDiagnostics(): DiagnosticResult = withContext(Dispatchers.IO) {
        // DNS резолв
        val dnsDomains = listOf("speed.cloudflare.com", "google.com", "cloudflare.com")
        val dnsTimes = mutableMapOf<String, Double>()
        var totalDns = 0.0
        
        for (domain in dnsDomains) {
            try {
                val start = System.nanoTime()
                java.net.InetAddress.getByName(domain)
                val time = (System.nanoTime() - start) / 1_000_000.0
                dnsTimes[domain] = time
                totalDns += time
            } catch (e: Exception) {
                dnsTimes[domain] = -1.0
            }
        }
        val avgDns = if (dnsTimes.isNotEmpty()) totalDns / dnsTimes.size else 0.0

        // Packet Loss (20 пингов)
        var lostPings = 0
        val totalPings = 20
        repeat(totalPings) {
            try {
                client.newCall(Request.Builder().url("https://speed.cloudflare.com/__down?bytes=0").head().build()).execute().use { }
            } catch (e: Exception) {
                lostPings++
            }
            delay(100)
        }
        val packetLoss = (lostPings.toDouble() / totalPings) * 100.0

        DiagnosticResult(
            dnsTimes = dnsTimes,
            avgDns = avgDns,
            packetLossDetailed = packetLoss,
            totalPings = totalPings,
            lostPings = lostPings,
            connectionType = detectConnectionType(),
            serverColo = detectServerColo()
        )
    }

    // Пункт 9: ограничение добавления потоков после 70% времени
    fun runFullTest(durationMs: Long = 12_000, serverColo: String = "AUTO") = flow {
        emit(SpeedSnapshot(phase = "ping", serverColo = serverColo))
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
            
            val (jitterRfc, _) = calculateJitter(pings)
            val packetLoss = (lostPackets.toDouble() / (it + 1)) * 100.0
            emit(SpeedSnapshot(pingMs = pings.average(), jitterMs = jitterRfc, packetLoss = packetLoss, serverColo = serverColo, phase = "ping"))
        }
        
        val avgPing = pings.average()
        val (jitterRfc, _) = calculateJitter(pings)
        val packetLoss = (lostPackets.toDouble() / totalPings) * 100.0
        emit(SpeedSnapshot(pingMs = avgPing, jitterMs = jitterRfc, packetLoss = packetLoss, serverColo = serverColo, phase = "ping_done"))

        // DOWNLOAD с AtomicLong (пункт 6)
        emit(SpeedSnapshot(phase = "download", pingMs = avgPing, jitterMs = jitterRfc, packetLoss = packetLoss, serverColo = serverColo))
        val totalDown = AtomicLong(0L)
        val startDown = System.currentTimeMillis()
        var currentThreads = 2
        var threadsFrozen = false

        coroutineScope {
            var jobs = (1..currentThreads).map { async {
                var local = 0L
                while (System.currentTimeMillis() - startDown < durationMs) {
                    try {
                        client.newCall(Request.Builder().url(downloadUrls.random()).build()).execute().use { resp ->
                            resp.body?.byteStream()?.use { input ->
                                val buf = ByteArray(32768)
                                var r: Int
                                while (input.read(buf).also { r = it } != -1) { local += r }
                            }
                        }
                    } catch (_: Exception) { }
                }
                local
            } }

            while (System.currentTimeMillis() - startDown < durationMs) {
                delay(500)
                val elapsed = (System.currentTimeMillis() - startDown) / 1000.0
                val elapsedPercent = elapsed / (durationMs / 1000.0)
                
                // Пункт 9: не добавляем потоки после 70% времени
                if (!threadsFrozen && elapsedPercent < 0.7) {
                    val currentTotal = totalDown.get() + jobs.sumOf { if (it.isCompleted) it.getCompleted() else 0L }
                    val currentSpeed = if (elapsed > 0) (currentTotal * 8.0 / 1_000_000) / elapsed else 0.0
                    val optimalThreads = getOptimalThreadCount(currentSpeed)
                    if (optimalThreads > currentThreads && currentThreads < 8) {
                        val newJobs = (1..(optimalThreads - currentThreads)).map { async {
                            var local = 0L
                            while (System.currentTimeMillis() - startDown < durationMs) {
                                try {
                                    client.newCall(Request.Builder().url(downloadUrls.random()).build()).execute().use { resp ->
                                        resp.body?.byteStream()?.use { input ->
                                            val buf = ByteArray(32768)
                                            var r: Int
                                            while (input.read(buf).also { r = it } != -1) { local += r }
                                        }
                                    }
                                } catch (_: Exception) { }
                            }
                            local
                        } }
                        jobs = jobs + newJobs
                        currentThreads = optimalThreads
                    }
                } else if (elapsedPercent >= 0.7) {
                    threadsFrozen = true
                }
                
                val newTotal = totalDown.get() + jobs.sumOf { if (it.isCompleted) it.getCompleted() else 0L }
                val newSpeed = if (elapsed > 0) (newTotal * 8.0 / 1_000_000) / elapsed else 0.0
                emit(SpeedSnapshot(currentSpeed = newSpeed, pingMs = avgPing, jitterMs = jitterRfc, packetLoss = packetLoss, activeThreads = currentThreads, serverColo = serverColo, phase = "download"))
            }
            jobs.forEach { totalDown.addAndGet(it.await()) }
        }

        val downSpeed = if ((System.currentTimeMillis() - startDown) > 0) (totalDown.get() * 8.0 / 1_000_000) / ((System.currentTimeMillis() - startDown) / 1000.0) else 0.0
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = 0.0, pingMs = avgPing, jitterMs = jitterRfc, packetLoss = packetLoss, currentSpeed = downSpeed, activeThreads = currentThreads, serverColo = serverColo, phase = "download_done"))

        // UPLOAD с адаптивным payload (пункт 8)
        emit(SpeedSnapshot(phase = "upload", downloadMbps = downSpeed, pingMs = avgPing, jitterMs = jitterRfc, packetLoss = packetLoss, serverColo = serverColo))
        val totalUp = AtomicLong(0L)
        val startUp = System.currentTimeMillis()
        val payloadSize = if (downSpeed > 100) 256 * 1024 else 64 * 1024 // 256KB для быстрых соединений
        val payload = ByteArray(payloadSize)
        currentThreads = 2
        threadsFrozen = false

        coroutineScope {
            var jobs = (1..currentThreads).map { async {
                var local = 0L
                while (System.currentTimeMillis() - startUp < durationMs) {
                    try {
                        client.newCall(Request.Builder().url("https://speed.cloudflare.com/__up").post(payload.toRequestBody("application/octet-stream".toMediaType())).build()).execute().use { }
                        local += payloadSize
                    } catch (_: Exception) { }
                }
                local
            } }

            while (System.currentTimeMillis() - startUp < durationMs) {
                delay(500)
                val elapsed = (System.currentTimeMillis() - startUp) / 1000.0
                val elapsedPercent = elapsed / (durationMs / 1000.0)
                
                if (!threadsFrozen && elapsedPercent < 0.7) {
                    val currentTotal = totalUp.get() + jobs.sumOf { if (it.isCompleted) it.getCompleted() else 0L }
                    val currentSpeed = if (elapsed > 0) (currentTotal * 8.0 / 1_000_000) / elapsed else 0.0
                    val optimalThreads = getOptimalThreadCount(currentSpeed)
                    if (optimalThreads > currentThreads && currentThreads < 8) {
                        val newJobs = (1..(optimalThreads - currentThreads)).map { async {
                            var local = 0L
                            while (System.currentTimeMillis() - startUp < durationMs) {
                                try {
                                    client.newCall(Request.Builder().url("https://speed.cloudflare.com/__up").post(payload.toRequestBody("application/octet-stream".toMediaType())).build()).execute().use { }
                                    local += payloadSize
                                } catch (_: Exception) { }
                            }
                            local
                        } }
                        jobs = jobs + newJobs
                        currentThreads = optimalThreads
                    }
                } else if (elapsedPercent >= 0.7) {
                    threadsFrozen = true
                }
                
                val newTotal = totalUp.get() + jobs.sumOf { if (it.isCompleted) it.getCompleted() else 0L }
                val newSpeed = if (elapsed > 0) (newTotal * 8.0 / 1_000_000) / elapsed else 0.0
                emit(SpeedSnapshot(currentSpeed = newSpeed, downloadMbps = downSpeed, pingMs = avgPing, jitterMs = jitterRfc, packetLoss = packetLoss, activeThreads = currentThreads, serverColo = serverColo, phase = "upload"))
            }
            jobs.forEach { totalUp.addAndGet(it.await()) }
        }

        val upSpeed = if ((System.currentTimeMillis() - startUp) > 0) (totalUp.get() * 8.0 / 1_000_000) / ((System.currentTimeMillis() - startUp) / 1000.0) else 0.0
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = upSpeed, pingMs = avgPing, jitterMs = jitterRfc, packetLoss = packetLoss, currentSpeed = upSpeed, activeThreads = currentThreads, serverColo = serverColo, phase = "done"))
    }.flowOn(Dispatchers.IO)
}

// --- 3. UPDATE CHECKER С org.json (пункт 5) ---
data class UpdateInfo(
    val isNewer: Boolean, 
    val newVersion: String, 
    val changelog: String, 
    val downloadUrl: String, 
    val expectedSize: Long = 0,
    val expectedSha256: String = ""
)

suspend fun checkForUpdate(): UpdateInfo? = withContext(Dispatchers.IO) {
    try {
        val client = OkHttpClient()
        val request = Request.Builder()
            .url("https://api.github.com/repos/$GITHUB_REPO/releases/latest")
            .header("Accept", "application/vnd.github+json")
            .build()
        val response = client.newCall(request).execute()
        if (!response.isSuccessful) return@withContext null

        val jsonStr = response.body?.string() ?: return@withContext null
        val json = JSONObject(jsonStr)
        
        val newVersion = json.optString("tag_name", "").replace("v", "")
        if (newVersion.isEmpty()) return@withContext null
        
        val changelogRaw = json.optString("body", "Нет описания")
            .replace("\\n", "\n")
            .replace("\\\"", "\"")
        
        val assets = json.optJSONArray("assets")
        var downloadUrl = ""
        var expectedSize = 0L
        var expectedSha256 = ""
        
        for (i in 0 until (assets?.length() ?: 0)) {
            val asset = assets?.optJSONObject(i) ?: continue
            val name = asset.optString("name", "")
            if (name.endsWith(".apk")) {
                downloadUrl = asset.optString("browser_download_url", "")
                expectedSize = asset.optLong("size", 0)
                // GitHub возвращает digest в формате "sha256:..."
                val digest = asset.optString("digest", "")
                if (digest.startsWith("sha256:")) {
                    expectedSha256 = digest.removePrefix("sha256:")
                }
                break
            }
        }
        
        if (downloadUrl.isEmpty()) return@withContext null
        
        val isNewer = compareVersions(newVersion, CURRENT_VERSION) > 0
        if (isNewer) UpdateInfo(true, newVersion, changelogRaw, downloadUrl, expectedSize, expectedSha256) else null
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

fun calculateSha256(file: File): String {
    val digest = java.security.MessageDigest.getInstance("SHA-256")
    file.inputStream().use { input ->
        val buffer = ByteArray(8192)
        var read: Int
        while (input.read(buffer).also { read = it } != -1) {
            digest.update(buffer, 0, read)
        }
    }
    return digest.digest().joinToString("") { "%02x".format(it) }
}

// Пункт 4: сохраняем путь к APK для повторной установки после разрешения
suspend fun downloadAndInstallApk(
    context: Context,
    url: String,
    expectedSize: Long,
    expectedSha256: String,
    onProgress: (Float) -> Unit,
    onError: (String) -> Unit,
    onNeedPermission: (File) -> Unit
) = withContext(Dispatchers.IO) {
    try {
        val file = File(context.cacheDir, "SpeedTest_Update.apk")
        
        // Если файл уже существует и размер совпадает — пропускаем скачивание
        if (!file.exists() || file.length() != expectedSize) {
            val client = OkHttpClient()
            val request = Request.Builder().url(url).build()
            val response = client.newCall(request).execute()
            if (!response.isSuccessful) {
                onError("Ошибка сети: HTTP ${response.code}")
                return@withContext
            }

            val body = response.body ?: run { onError("Пустой ответ"); return@withContext }
            val contentLength = body.contentLength()
            
            if (expectedSize > 0 && contentLength > 0) {
                val sizeDiff = kotlin.math.abs(contentLength - expectedSize).toDouble() / expectedSize
                if (sizeDiff > 0.1) {
                    onError("⚠️ Размер не совпадает! Ожидалось: ${expectedSize / 1024 / 1024}MB")
                    return@withContext
                }
            }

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

            // Пункт 10: SHA-256 обязателен если GitHub вернул хеш
            if (expectedSha256.isNotEmpty()) {
                val actualSha256 = calculateSha256(file)
                if (actualSha256.lowercase() != expectedSha256.lowercase()) {
                    file.delete()
                    onError("⚠️ Хеш не совпадает! Возможна подмена APK.")
                    return@withContext
                }
            }
        }

        // Проверка разрешения
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            if (!context.packageManager.canRequestPackageInstalls()) {
                onNeedPermission(file) // Передаём файл для повторной установки
                return@withContext
            }
        }

        // Установка
        val uri = FileProvider.getUriForFile(context, "${context.packageName}.fileprovider", file)
        var launched = false
        try {
            val intent = Intent(Intent.ACTION_VIEW).apply {
                setDataAndType(uri, "application/vnd.android.package-archive")
                flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION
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

        if (!launched) onError("Не удалось запустить установщик.")
    } catch (e: Exception) {
        withContext(Dispatchers.Main) { onError("Ошибка: ${e.message ?: "неизвестная"}") }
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
    val downloadError: String? = null,
    val downloadedApkFile: String? = null, // Пункт 4: путь к APK
    val expectedSpeed: Double = 100.0,
    val serverColo: String = "AUTO",
    val diagnostics: DiagnosticResult? = null,
    val isRunningDiagnostics: Boolean = false
)

class SpeedTestViewModel(context: Context) : ViewModel() {
    private val engine = SpeedTestEngine(context.applicationContext)
    private val dao = AppDatabase.getInstance(context).speedTestDao()
    private val _state = MutableStateFlow(UiState())
    val state: StateFlow<UiState> = _state.asStateFlow()
    private val appContext = context.applicationContext

    init {
        viewModelScope.launch {
            dao.getAll().collect { _state.value = _state.value.copy(history = it) }
            val colo = engine.detectServerColo()
            _state.value = _state.value.copy(serverColo = colo)
        }
    }

    fun startTest() {
        if (_state.value.isRunning) return
        _state.value = _state.value.copy(isRunning = true, snapshot = SpeedSnapshot(), showNoUpdateDialog = false)
        viewModelScope.launch {
            engine.runFullTest(serverColo = _state.value.serverColo).collect { snap ->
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
                            activeThreads = snap.activeThreads,
                            serverColo = snap.serverColo
                        ))
                    }
                    _state.value = _state.value.copy(isRunning = false)
                }
            }
        }
    }

    fun runDiagnostics() {
        if (_state.value.isRunningDiagnostics) return
        _state.value = _state.value.copy(isRunningDiagnostics = true, diagnostics = null)
        viewModelScope.launch {
            val result = engine.runDiagnostics()
            _state.value = _state.value.copy(diagnostics = result, isRunningDiagnostics = false, serverColo = result.serverColo)
        }
    }

    fun setExpectedSpeed(speed: Double) {
        _state.value = _state.value.copy(expectedSpeed = speed.coerceIn(1.0, 10000.0))
    }

    fun clearHistory() { viewModelScope.launch { dao.clear() } }
    fun dismissUpdate() { _state.value = _state.value.copy(updateInfo = null, isDownloading = false, downloadProgress = 0f, downloadError = null, downloadedApkFile = null) }
    fun dismissNoUpdate() { _state.value = _state.value.copy(showNoUpdateDialog = false) }

    // Пункт 4: установка с сохранённым APK
    fun installUpdate() {
        val update = _state.value.updateInfo ?: return
        val savedApkPath = _state.value.downloadedApkFile
        
        if (savedApkPath != null) {
            // APK уже скачан — сразу устанавливаем
            val file = File(savedApkPath)
            if (file.exists()) {
                viewModelScope.launch {
                    installApkFromFile(file)
                }
                return
            }
        }
        
        _state.value = _state.value.copy(isDownloading = true, downloadProgress = 0f, downloadError = null)
        viewModelScope.launch {
            downloadAndInstallApk(
                context = appContext, url = update.downloadUrl,
                expectedSize = update.expectedSize, expectedSha256 = update.expectedSha256,
                onProgress = { p -> _state.value = _state.value.copy(downloadProgress = p) },
                onError = { err -> _state.value = _state.value.copy(isDownloading = false, downloadError = err) },
                onNeedPermission = { file ->
                    _state.value = _state.value.copy(
                        isDownloading = false,
                        downloadError = "Нужно разрешение. Нажмите 'Настройки'.",
                        downloadedApkFile = file.absolutePath // Сохраняем путь
                    )
                }
            )
        }
    }

    private suspend fun installApkFromFile(file: File) = withContext(Dispatchers.Main) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            if (!appContext.packageManager.canRequestPackageInstalls()) {
                _state.value = _state.value.copy(downloadError = "Нужно разрешение. Нажмите 'Настройки'.")
                return@withContext
            }
        }
        try {
            val uri = FileProvider.getUriForFile(appContext, "${appContext.packageName}.fileprovider", file)
            val intent = Intent(Intent.ACTION_VIEW).apply {
                setDataAndType(uri, "application/vnd.android.package-archive")
                flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION
            }
            appContext.startActivity(intent)
        } catch (e: Exception) {
            _state.value = _state.value.copy(downloadError = "Ошибка установки: ${e.message}")
        }
    }

    fun openInstallSettings() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            try {
                val intent = Intent(Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES, Uri.parse("package:${appContext.packageName}")).apply { flags = Intent.FLAG_ACTIVITY_NEW_TASK }
                appContext.startActivity(intent)
            } catch (e: Exception) {
                _state.value = _state.value.copy(downloadError = "Настройки недоступны.")
            }
        }
    }

    fun checkForUpdates() {
        if (_state.value.isCheckingUpdate) return
        _state.value = _state.value.copy(isCheckingUpdate = true, updateInfo = null, showNoUpdateDialog = false, downloadError = null, isDownloading = false, downloadProgress = 0f)
        viewModelScope.launch {
            val update = checkForUpdate()
            if (update != null) _state.value = _state.value.copy(updateInfo = update, isCheckingUpdate = false)
            else _state.value = _state.value.copy(showNoUpdateDialog = true, isCheckingUpdate = false)
        }
    }

    // Пункт 17: Locale.US
    fun shareReport(): String {
        val s = _state.value.snapshot
        val e = _state.value.expectedSpeed
        val percent = if (e > 0) (s.downloadMbps / e * 100).toInt() else 0
        return """
Speed Test Report v$CURRENT_VERSION
================================
📡 Сервер: ${s.serverColo}
⬇️ Download: ${String.format(Locale.US, "%.1f", s.downloadMbps)} Mbps ($percent% от тарифа ${e.toInt()} Mbps)
⬆️ Upload: ${String.format(Locale.US, "%.1f", s.uploadMbps)} Mbps
📶 Ping: ${String.format(Locale.US, "%.0f", s.pingMs)} ms
📊 Jitter (RFC 3550): ${String.format(Locale.US, "%.1f", s.jitterMs)} ms
❌ Packet Loss: ${String.format(Locale.US, "%.1f", s.packetLoss)}%
🧵 Threads: ${s.activeThreads}
================================
        """.trimIndent()
    }
}

// --- 5. UI COMPONENTS ---

// Пункт 13: динамический maxSpeed
@Composable
fun NeonSpeedometer(speedMbps: Double, activeThreads: Int, modifier: Modifier = Modifier) {
    val dynamicMaxSpeed = maxOf(500.0, speedMbps * 1.2)
    val targetFraction = (speedMbps / dynamicMaxSpeed).coerceIn(0.0, 1.0).toFloat()
    val animatedFraction by animateFloatAsState(targetValue = targetFraction, animationSpec = tween(durationMillis = 100, easing = FastOutSlowInEasing), label = "speed")
    val color = when { animatedFraction < 0.3f -> Color(0xFF007AFF); animatedFraction < 0.7f -> Color(0xFF5856D6); else -> Color(0xFFFF2D55) }

    Box(modifier = modifier.size(380.dp), contentAlignment = Alignment.Center) {
        Canvas(modifier = Modifier.fillMaxSize()) {
            val radius = size.minDimension / 2
            val center = Offset(size.width / 2, size.height / 2)
            drawCircle(color = color.copy(alpha = 0.15f * animatedFraction), radius = radius * 0.75f, center = center)
            drawCircle(color = color.copy(alpha = 0.08f * animatedFraction), radius = radius * 0.95f, center = center)
        }
        Canvas(modifier = Modifier.fillMaxSize()) {
            val strokeWidth = 24f
            val radius = (size.minDimension - strokeWidth) / 2
            val center = Offset(size.width / 2, size.height / 2)
            drawArc(color = Color.White.copy(alpha = 0.1f), startAngle = 135f, sweepAngle = 270f, useCenter = false, topLeft = Offset(center.x - radius, center.y - radius), size = androidx.compose.ui.geometry.Size(radius * 2, radius * 2), style = Stroke(width = strokeWidth, cap = StrokeCap.Round))
            drawArc(brush = Brush.sweepGradient(colors = listOf(color, color.copy(alpha = 0.4f)), center = center), startAngle = 135f, sweepAngle = 270f * animatedFraction, useCenter = false, topLeft = Offset(center.x - radius, center.y - radius), size = androidx.compose.ui.geometry.Size(radius * 2, radius * 2), style = Stroke(width = strokeWidth, cap = StrokeCap.Round))
            for (i in 0..10) {
                val angle = Math.toRadians((135 + i * 27).toDouble())
                val inner = radius - 40f; val outer = radius - 12f
                drawLine(color = Color.White.copy(alpha = if (i <= animatedFraction * 10) 0.7f else 0.25f), start = Offset(center.x + cos(angle).toFloat() * inner, center.y + sin(angle).toFloat() * inner), end = Offset(center.x + cos(angle).toFloat() * outer, center.y + sin(angle).toFloat() * outer), strokeWidth = 3f, cap = StrokeCap.Round)
            }
        }
        Column(horizontalAlignment = Alignment.CenterHorizontally) {
            Text(text = String.format(Locale.US, "%.1f", speedMbps), fontSize = 84.sp, fontWeight = FontWeight.Bold, color = Color.White, style = androidx.compose.ui.text.TextStyle(shadow = androidx.compose.ui.graphics.Shadow(color = color.copy(alpha = 0.6f), blurRadius = 12f)))
            Text("Mbps", color = Color.White.copy(alpha = 0.6f), fontSize = 22.sp, fontWeight = FontWeight.Light)
            Spacer(Modifier.height(8.dp))
            Row(horizontalArrangement = Arrangement.Center) { repeat(activeThreads) { Box(modifier = Modifier.size(8.dp).padding(2.dp).background(color, RoundedCornerShape(2.dp))) } }
            Text("🧵 $activeThreads потоков", color = Color.White.copy(alpha = 0.5f), fontSize = 14.sp)
        }
    }
}

@Composable
fun LiquidGlassCard(modifier: Modifier = Modifier, content: @Composable () -> Unit) {
    Card(modifier = modifier.drawBehind { drawRect(brush = Brush.verticalGradient(colors = listOf(Color.White.copy(alpha = 0.15f), Color.White.copy(alpha = 0.02f), Color.Transparent), startY = 0f, endY = size.height * 0.5f), topLeft = Offset(0f, 0f), size = androidx.compose.ui.geometry.Size(size.width, size.height)) }.border(width = 1.dp, brush = Brush.linearGradient(colors = listOf(Color.White.copy(alpha = 0.3f), Color.White.copy(alpha = 0.05f), Color.White.copy(alpha = 0.2f))), shape = RoundedCornerShape(20.dp)), shape = RoundedCornerShape(20.dp), colors = CardDefaults.cardColors(containerColor = Color.White.copy(alpha = 0.08f)), elevation = CardDefaults.cardElevation(defaultElevation = 0.dp)) { content() }
}

// Пункты 14, 15: защита от закрытия во время скачивания
@Composable
fun UpdateDialog(updateInfo: UpdateInfo, isDownloading: Boolean, downloadProgress: Float, downloadError: String?, onInstall: () -> Unit, onDismiss: () -> Unit, onOpenSettings: () -> Unit) {
    Dialog(
        onDismissRequest = { if (!isDownloading) onDismiss() },
        properties = DialogProperties(
            usePlatformDefaultWidth = false,
            dismissOnBackPress = !isDownloading,
            dismissOnClickOutside = !isDownloading
        )
    ) {
        Card(modifier = Modifier.width(750.dp).padding(16.dp).drawBehind { drawRect(brush = Brush.verticalGradient(colors = listOf(Color.White.copy(alpha = 0.12f), Color.Transparent), startY = 0f, endY = size.height * 0.4f)) }.border(width = 1.dp, brush = Brush.linearGradient(colors = listOf(Color.White.copy(alpha = 0.3f), Color.White.copy(alpha = 0.05f), Color.White.copy(alpha = 0.2f))), shape = RoundedCornerShape(24.dp)), shape = RoundedCornerShape(24.dp), colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.95f))) {
            Column(modifier = Modifier.padding(40.dp)) {
                Text("🚀 Доступно обновление!", color = Color(0xFF007AFF), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(12.dp))
                Text("Новая версия: ${updateInfo.newVersion}", color = Color.White, fontSize = 22.sp)
                if (updateInfo.expectedSha256.isNotEmpty()) { Spacer(Modifier.height(8.dp)); Text("🔐 SHA-256: ${updateInfo.expectedSha256.take(16)}...", color = Color(0xFF34C759), fontSize = 14.sp) }
                Spacer(Modifier.height(20.dp))
                Text("Список изменений:", color = Color.White.copy(alpha = 0.7f), fontSize = 20.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(12.dp))
                Text(updateInfo.changelog, color = Color.White.copy(alpha = 0.9f), fontSize = 20.sp, lineHeight = 28.sp)
                
                if (isDownloading) {
                    Spacer(Modifier.height(24.dp))
                    Text("⬇️ Скачивание... ${String.format(Locale.US, "%.0f", downloadProgress * 100)}%", color = Color(0xFF007AFF), fontSize = 20.sp, fontWeight = FontWeight.Bold)
                    Spacer(Modifier.height(8.dp))
                    LinearProgressIndicator(progress = { downloadProgress }, modifier = Modifier.fillMaxWidth().height(10.dp).clip(RoundedCornerShape(5.dp)), color = Color(0xFF007AFF), trackColor = Color.White.copy(alpha = 0.1f))
                }
                
                if (downloadError != null) { Spacer(Modifier.height(20.dp)); Text("⚠️ $downloadError", color = Color(0xFFFF9500), fontSize = 18.sp, fontWeight = FontWeight.Medium) }
                Spacer(Modifier.height(32.dp))
                Row(horizontalArrangement = Arrangement.End, modifier = Modifier.fillMaxWidth()) {
                    Button(onClick = onDismiss, enabled = !isDownloading, modifier = Modifier.size(width = 180.dp, height = 60.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) { Text("Позже", fontSize = 18.sp, color = Color.White) }
                    Spacer(Modifier.width(16.dp))
                    if (downloadError != null && downloadError.contains("разрешение", ignoreCase = true)) {
                        Button(onClick = onOpenSettings, modifier = Modifier.size(width = 240.dp, height = 60.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFFFF9500))) { Text("Настройки", fontSize = 18.sp, fontWeight = FontWeight.Bold, color = Color.Black) }
                    } else if (!isDownloading) {
                        Button(onClick = onInstall, modifier = Modifier.size(width = 200.dp, height = 60.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) { Text("Обновить", fontSize = 18.sp, fontWeight = FontWeight.Bold, color = Color.White) }
                    } else {
                        CircularProgressIndicator(color = Color(0xFF007AFF), modifier = Modifier.size(60.dp), strokeWidth = 4.dp)
                    }
                }
            }
        }
    }
}

@Composable
fun NoUpdateDialog(onDismiss: () -> Unit) {
    Dialog(onDismissRequest = onDismiss, properties = DialogProperties(usePlatformDefaultWidth = false)) {
        Card(modifier = Modifier.width(500.dp).padding(16.dp).drawBehind { drawRect(brush = Brush.verticalGradient(colors = listOf(Color.White.copy(alpha = 0.12f), Color.Transparent), startY = 0f, endY = size.height * 0.4f)) }.border(width = 1.dp, brush = Brush.linearGradient(colors = listOf(Color.White.copy(alpha = 0.3f), Color.White.copy(alpha = 0.05f), Color.White.copy(alpha = 0.2f))), shape = RoundedCornerShape(24.dp)), shape = RoundedCornerShape(24.dp), colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.9f))) {
            Column(modifier = Modifier.padding(40.dp), horizontalAlignment = Alignment.CenterHorizontally) {
                Text("✅ Обновлений нет", color = Color(0xFF34C759), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(16.dp))
                Text("У вас установлена последняя версия", color = Color.White.copy(alpha = 0.7f), fontSize = 20.sp)
                Spacer(Modifier.height(32.dp))
                Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.5f), fontSize = 18.sp)
                Spacer(Modifier.height(24.dp))
                Button(onClick = onDismiss, modifier = Modifier.size(width = 160.dp, height = 56.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) { Text("OK", fontSize = 18.sp, color = Color.White) }
            }
        }
    }
}

// Пункт 16: кнопка ПОВТОРИТЬ только при diagnostics != null
@Composable
fun DiagnosticScreen(diagnostics: DiagnosticResult?, isRunning: Boolean, onRun: () -> Unit, onBack: () -> Unit) {
    Box(modifier = Modifier.fillMaxSize().background(Brush.linearGradient(colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)), start = Offset(0f, 0f), end = Offset(1f, 1f))).padding(40.dp)) {
        Column {
            Text("🔬 ДИАГНОСТИКА СЕТИ", fontSize = 34.sp, fontWeight = FontWeight.Bold, color = Color.White)
            Spacer(Modifier.height(24.dp))
            
            if (isRunning) {
                Box(modifier = Modifier.fillMaxWidth().height(400.dp), contentAlignment = Alignment.Center) {
                    Column(horizontalAlignment = Alignment.CenterHorizontally) {
                        Text("⏳ Запуск диагностики...", color = Color(0xFF007AFF), fontSize = 24.sp)
                        Spacer(Modifier.height(16.dp))
                        CircularProgressIndicator(color = Color(0xFF007AFF), strokeWidth = 4.dp)
                    }
                }
            } else if (diagnostics == null) {
                Box(modifier = Modifier.fillMaxWidth().height(400.dp), contentAlignment = Alignment.Center) {
                    Column(horizontalAlignment = Alignment.CenterHorizontally) {
                        Text("Нажмите кнопку для запуска", color = Color.White.copy(alpha = 0.6f), fontSize = 22.sp)
                        Spacer(Modifier.height(24.dp))
                        Button(onClick = onRun, modifier = Modifier.size(width = 280.dp, height = 64.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) { Text("ЗАПУСТИТЬ ДИАГНОСТИКУ", fontSize = 18.sp, fontWeight = FontWeight.Bold, color = Color.White) }
                    }
                }
            } else {
                LazyColumn(verticalArrangement = Arrangement.spacedBy(12.dp)) {
                    item {
                        LiquidGlassCard(modifier = Modifier.fillMaxWidth()) {
                            Column(modifier = Modifier.padding(20.dp)) {
                                Text("🌍 Сервер Cloudflare", color = Color.White.copy(alpha = 0.7f), fontSize = 16.sp)
                                Spacer(Modifier.height(8.dp))
                                Text(diagnostics.serverColo, color = Color(0xFF007AFF), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                            }
                        }
                    }
                    item {
                        LiquidGlassCard(modifier = Modifier.fillMaxWidth()) {
                            Column(modifier = Modifier.padding(20.dp)) {
                                Text("🔍 DNS Резолв (среднее)", color = Color.White.copy(alpha = 0.7f), fontSize = 16.sp)
                                Spacer(Modifier.height(8.dp))
                                Text("${String.format(Locale.US, "%.0f", diagnostics.avgDns)} ms", color = Color(0xFF34C759), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                                Spacer(Modifier.height(12.dp))
                                diagnostics.dnsTimes.forEach { (domain, time) ->
                                    Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                        Text(domain, color = Color.White.copy(alpha = 0.6f), fontSize = 14.sp)
                                        Text(if (time < 0) "Ошибка" else "${String.format(Locale.US, "%.0f", time)} ms", color = if (time < 0) Color(0xFFFF3B30) else Color.White, fontSize = 14.sp)
                                    }
                                }
                            }
                        }
                    }
                    item {
                        LiquidGlassCard(modifier = Modifier.fillMaxWidth()) {
                            Column(modifier = Modifier.padding(20.dp)) {
                                Text("❌ Packet Loss (20 пингов)", color = Color.White.copy(alpha = 0.7f), fontSize = 16.sp)
                                Spacer(Modifier.height(8.dp))
                                Text("${String.format(Locale.US, "%.1f", diagnostics.packetLossDetailed)}%", color = if (diagnostics.packetLossDetailed > 5) Color(0xFFFF3B30) else Color(0xFF34C759), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                                Spacer(Modifier.height(8.dp))
                                Text("Потеряно: ${diagnostics.lostPings} из ${diagnostics.totalPings}", color = Color.White.copy(alpha = 0.6f), fontSize = 14.sp)
                            }
                        }
                    }
                    item {
                        LiquidGlassCard(modifier = Modifier.fillMaxWidth()) {
                            Column(modifier = Modifier.padding(20.dp)) {
                                Text("📶 Тип соединения", color = Color.White.copy(alpha = 0.7f), fontSize = 16.sp)
                                Spacer(Modifier.height(8.dp))
                                Text(diagnostics.connectionType, color = Color(0xFF5856D6), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                            }
                        }
                    }
                    item {
                        LiquidGlassCard(modifier = Modifier.fillMaxWidth()) {
                            Column(modifier = Modifier.padding(20.dp)) {
                                Text("📊 О Jitter", color = Color.White.copy(alpha = 0.7f), fontSize = 16.sp)
                                Spacer(Modifier.height(8.dp))
                                Text("RFC 3550 (сглаженный)", color = Color(0xFFFF9500), fontSize = 20.sp, fontWeight = FontWeight.Bold)
                                Spacer(Modifier.height(8.dp))
                                Text("Меньше = стабильнее соединение", color = Color.White.copy(alpha = 0.5f), fontSize = 14.sp)
                            }
                        }
                    }
                }
            }
            Spacer(Modifier.height(24.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                Button(onClick = onBack, modifier = Modifier.size(width = 160.dp, height = 56.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) { Text("НАЗАД", fontSize = 18.sp, fontWeight = FontWeight.Bold, color = Color.White) }
                if (diagnostics != null && !isRunning) {
                    Button(onClick = onRun, modifier = Modifier.size(width = 220.dp, height = 56.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) { Text("ПОВТОРИТЬ", fontSize = 18.sp, fontWeight = FontWeight.Bold, color = Color.White) }
                }
            }
        }
    }
}

@Composable
fun HomeScreen(state: UiState, onStartClick: () -> Unit, onAnalyticsClick: () -> Unit, onDiagnosticClick: () -> Unit, onCheckUpdateClick: () -> Unit, onInstallUpdate: () -> Unit, onDismissUpdate: () -> Unit, onDismissNoUpdate: () -> Unit, onOpenSettings: () -> Unit, onShareReport: () -> Unit, onExpectedSpeedChange: (Double) -> Unit) {
    Box(modifier = Modifier.fillMaxSize().background(Brush.linearGradient(colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)), start = Offset(0f, 0f), end = Offset(1f, 1f))).padding(40.dp)) {
        Column(modifier = Modifier.fillMaxSize(), horizontalAlignment = Alignment.CenterHorizontally) {
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween, verticalAlignment = Alignment.CenterVertically) {
                Text("SPEED TEST", fontSize = 38.sp, fontWeight = FontWeight.Bold, color = Color.White)
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Text("🌍 ${state.serverColo}", color = Color(0xFF007AFF), fontSize = 14.sp)
                    Spacer(Modifier.width(12.dp))
                    Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.4f), fontSize = 16.sp)
                }
            }
            Spacer(Modifier.height(16.dp))

            if (state.snapshot.phase == "done" || state.snapshot.phase == "download_done" || state.snapshot.phase == "upload_done") {
                val percent = if (state.expectedSpeed > 0) (state.snapshot.downloadMbps / state.expectedSpeed * 100).toInt().coerceIn(0, 999) else 0
                val percentColor = when { percent >= 90 -> Color(0xFF34C759); percent >= 50 -> Color(0xFFFF9500); else -> Color(0xFFFF3B30) }
                
                Row(horizontalArrangement = Arrangement.spacedBy(16.dp)) {
                    LiquidGlassCard(modifier = Modifier.size(width = 220.dp, height = 100.dp)) {
                        Column(modifier = Modifier.fillMaxSize().padding(16.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                            Text("⬇️ ЗАГРУЗКА", color = Color.White.copy(alpha = 0.7f), fontSize = 14.sp, fontWeight = FontWeight.Medium)
                            Spacer(Modifier.height(4.dp))
                            Text(String.format(Locale.US, "%.1f Mbps", state.snapshot.downloadMbps), color = Color(0xFF007AFF), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                            Text("$percent% от тарифа", color = percentColor, fontSize = 14.sp, fontWeight = FontWeight.Bold)
                        }
                    }
                    LiquidGlassCard(modifier = Modifier.size(width = 220.dp, height = 100.dp)) {
                        Column(modifier = Modifier.fillMaxSize().padding(16.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                            Text("⬆️ ОТДАЧА", color = Color.White.copy(alpha = 0.7f), fontSize = 14.sp, fontWeight = FontWeight.Medium)
                            Spacer(Modifier.height(4.dp))
                            Text(String.format(Locale.US, "%.1f Mbps", state.snapshot.uploadMbps), color = Color(0xFF34C759), fontSize = 32.sp, fontWeight = FontWeight.Bold)
                        }
                    }
                }
            } else {
                val statusText = when (state.snapshot.phase) {
                    "ping" -> "📡 Измеряем пинг... ${String.format(Locale.US, "%.0f", state.snapshot.pingMs)} ms"
                    "ping_done" -> "✅ Пинг: ${String.format(Locale.US, "%.0f", state.snapshot.pingMs)} ms | Потери: ${String.format(Locale.US, "%.1f", state.snapshot.packetLoss)}%"
                    "download" -> "⬇️ Загрузка... ${String.format(Locale.US, "%.1f", state.snapshot.currentSpeed)} Mbps (🧵${state.snapshot.activeThreads})"
                    "upload" -> "⬆️ Отдача... ${String.format(Locale.US, "%.1f", state.snapshot.currentSpeed)} Mbps (🧵${state.snapshot.activeThreads})"
                    else -> "Нажмите СТАРТ для начала теста"
                }
                Text(statusText, color = Color.White.copy(alpha = 0.85f), fontSize = 22.sp, fontWeight = FontWeight.Medium)
            }
            Spacer(Modifier.height(24.dp))

            NeonSpeedometer(speedMbps = state.snapshot.currentSpeed, activeThreads = state.snapshot.activeThreads)
            Spacer(Modifier.height(24.dp))

            Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                Text("Тариф:", color = Color.White.copy(alpha = 0.6f), fontSize = 16.sp)
                Button(onClick = { onExpectedSpeedChange(state.expectedSpeed - 10) }, modifier = Modifier.size(40.dp), shape = RoundedCornerShape(8.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) { Text("-", fontSize = 20.sp, color = Color.White) }
                Text("${state.expectedSpeed.toInt()} Mbps", color = Color(0xFFFF9500), fontSize = 18.sp, fontWeight = FontWeight.Bold)
                Button(onClick = { onExpectedSpeedChange(state.expectedSpeed + 10) }, modifier = Modifier.size(40.dp), shape = RoundedCornerShape(8.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) { Text("+", fontSize = 20.sp, color = Color.White) }
            }

            Spacer(Modifier.height(24.dp))

            Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                Button(onClick = onStartClick, enabled = !state.isRunning, modifier = Modifier.size(width = 140.dp, height = 52.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = if (state.isRunning) Color(0xFF3A3A3C) else Color(0xFF007AFF), contentColor = Color.White, disabledContainerColor = Color(0xFF3A3A3C))) { Text(if (state.isRunning) "ТЕСТ..." else "СТАРТ", fontSize = 16.sp, fontWeight = FontWeight.Bold) }
                Button(onClick = onAnalyticsClick, modifier = Modifier.size(width = 140.dp, height = 52.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF5856D6), contentColor = Color.White)) { Text("ИСТОРИЯ", fontSize = 14.sp, fontWeight = FontWeight.Bold) }
                Button(onClick = onDiagnosticClick, modifier = Modifier.size(width = 140.dp, height = 52.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF34C759), contentColor = Color.White)) { Text("ДИАГНОСТ", fontSize = 12.sp, fontWeight = FontWeight.Bold) }
                Button(onClick = onCheckUpdateClick, enabled = !state.isCheckingUpdate, modifier = Modifier.size(width = 140.dp, height = 52.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C), contentColor = Color.White, disabledContainerColor = Color(0xFF2C2C2E))) { Text(if (state.isCheckingUpdate) "..." else "ОБНОВИТЬ", fontSize = 12.sp, fontWeight = FontWeight.Bold) }
            }

            Spacer(Modifier.height(16.dp))
            Button(onClick = onShareReport, modifier = Modifier.size(width = 200.dp, height = 44.dp), shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF5856D6).copy(alpha = 0.5f), contentColor = Color.White)) { Text("📤 Поделиться отчётом", fontSize = 14.sp) }
        }

        if (state.updateInfo != null) UpdateDialog(updateInfo = state.updateInfo!!, isDownloading = state.isDownloading, downloadProgress = state.downloadProgress, downloadError = state.downloadError, onInstall = onInstallUpdate, onDismiss = onDismissUpdate, onOpenSettings = onOpenSettings)
        if (state.showNoUpdateDialog) NoUpdateDialog(onDismiss = onDismissNoUpdate)
    }
}

@Composable
fun AnalyticsScreen(history: List<SpeedTestEntity>, onBack: () -> Unit, onClear: () -> Unit) {
    val dateFormat = remember { SimpleDateFormat("dd.MM HH:mm", Locale.getDefault()) }
    Box(modifier = Modifier.fillMaxSize().background(Brush.linearGradient(colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)), start = Offset(0f, 0f), end = Offset(1f, 1f))).padding(40.dp)) {
        Column {
            Text("ИСТОРИЯ ТЕСТОВ", fontSize = 34.sp, fontWeight = FontWeight.Bold, color = Color.White)
            Spacer(Modifier.height(24.dp))
            if (history.isEmpty()) {
                Box(modifier = Modifier.fillMaxWidth().height(300.dp), contentAlignment = Alignment.Center) { Text("История пуста. Запустите первый тест!", color = Color.White.copy(alpha = 0.5f), fontSize = 20.sp) }
            } else {
                LazyColumn(modifier = Modifier.fillMaxWidth().weight(1f), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                    items(history) { test ->
                        LiquidGlassCard(modifier = Modifier.fillMaxWidth()) {
                            Row(modifier = Modifier.padding(20.dp).fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Column {
                                    Text(dateFormat.format(test.timestamp), color = Color.White.copy(alpha = 0.5f), fontSize = 14.sp)
                                    Spacer(Modifier.height(6.dp))
                                    Text("↓ ${String.format(Locale.US, "%.1f", test.downloadMbps)} Mbps", color = Color(0xFF007AFF), fontSize = 22.sp, fontWeight = FontWeight.Bold)
                                    Text("↑ ${String.format(Locale.US, "%.1f", test.uploadMbps)} Mbps", color = Color(0xFF34C759), fontSize = 16.sp)
                                    Text("🌍 ${test.serverColo}", color = Color(0xFF5856D6), fontSize = 12.sp)
                                }
                                Column(horizontalAlignment = Alignment.End) {
                                    Text("Ping: ${String.format(Locale.US, "%.0f", test.pingMs)} ms", color = Color(0xFFFF9500), fontSize = 16.sp)
                                    Text("Jitter: ${String.format(Locale.US, "%.1f", test.jitterMs)} ms", color = Color(0xFFFF2D55), fontSize = 14.sp)
                                    Text("Потери: ${String.format(Locale.US, "%.1f", test.packetLoss)}%", color = Color(0xFFFF3B30), fontSize = 14.sp)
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
            // Пункт 18: viewModel() кэшируется автоматически
            val viewModel: SpeedTestViewModel = viewModel(factory = object : androidx.lifecycle.ViewModelProvider.Factory {
                override fun <T : androidx.lifecycle.ViewModel> create(modelClass: Class<T>): T = SpeedTestViewModel(context) as T
            })
            val state by viewModel.state.collectAsState()
            val navController = rememberNavController()

            MaterialTheme(colorScheme = darkColorScheme(primary = Color(0xFF007AFF), background = Color(0xFF0A0A0F), surface = Color(0xFF1C1C1E), onBackground = Color.White, onSurface = Color.White)) {
                NavHost(navController, startDestination = "home") {
                    composable("home") {
                        HomeScreen(
                            state = state,
                            onStartClick = viewModel::startTest,
                            onAnalyticsClick = { navController.navigate("analytics") },
                            onDiagnosticClick = { navController.navigate("diagnostic") },
                            onCheckUpdateClick = { viewModel.checkForUpdates() },
                            onInstallUpdate = viewModel::installUpdate,
                            onDismissUpdate = viewModel::dismissUpdate,
                            onDismissNoUpdate = viewModel::dismissNoUpdate,
                            onOpenSettings = viewModel::openInstallSettings,
                            onShareReport = {
                                val report = viewModel.shareReport()
                                val intent = Intent(Intent.ACTION_SEND).apply {
                                    type = "text/plain"
                                    putExtra(Intent.EXTRA_TEXT, report)
                                }
                                context.startActivity(Intent.createChooser(intent, "Поделиться отчётом"))
                            },
                            onExpectedSpeedChange = viewModel::setExpectedSpeed
                        )
                    }
                    composable("analytics") { AnalyticsScreen(state.history, { navController.popBackStack() }, viewModel::clearHistory) }
                    composable("diagnostic") { DiagnosticScreen(state.diagnostics, state.isRunningDiagnostics, { viewModel.runDiagnostics() }, { navController.popBackStack() }) }
                }
            }
        }
    }
}
