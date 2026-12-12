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
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.core.*
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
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
import kotlinx.coroutines.*
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONObject
import java.io.File
import java.io.FileOutputStream
import java.text.SimpleDateFormat
import java.util.*
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.cos
import kotlin.math.max
import kotlin.math.sin
import kotlin.math.sqrt

const val CURRENT_VERSION = "0.2.3"
const val GITHUB_REPO = "AvedEd/SpeedTestTV"

// --- DATABASE ---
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
    val serverColo: String = "AUTO",
    val expectedSpeedAtTest: Double = 100.0
)

@Dao
interface SpeedTestDao {
    @Insert suspend fun insert(test: SpeedTestEntity)
    @Query("SELECT * FROM speed_tests ORDER BY timestamp DESC LIMIT 50") fun getAll(): kotlinx.coroutines.flow.Flow<List<SpeedTestEntity>>
    @Query("DELETE FROM speed_tests") suspend fun clear()
}

@Database(entities = [SpeedTestEntity::class], version = 4, exportSchema = false)
abstract class AppDatabase : RoomDatabase() {
    abstract fun speedTestDao(): SpeedTestDao
    companion object {
        @Volatile private var INSTANCE: AppDatabase? = null
        val MIGRATION_2_3 = object : Migration(2, 3) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE speed_tests ADD COLUMN serverColo TEXT NOT NULL DEFAULT 'AUTO'")
            }
        }
        val MIGRATION_3_4 = object : Migration(3, 4) {
            override fun migrate(db: SupportSQLiteDatabase) {
                db.execSQL("ALTER TABLE speed_tests ADD COLUMN expectedSpeedAtTest REAL NOT NULL DEFAULT 100.0")
            }
        }
        fun getInstance(context: Context): AppDatabase {
            return INSTANCE ?: synchronized(this) {
                INSTANCE ?: Room.databaseBuilder(context.applicationContext, AppDatabase::class.java, "speed_db")
                    .addMigrations(MIGRATION_2_3, MIGRATION_3_4)
                    .fallbackToDestructiveMigration()
                    .build().also { INSTANCE = it }
            }
        }
    }
}

// --- ERROR TYPES ---
enum class UpdateErrorType { PERMISSION, NETWORK, HASH, INSTALL, UNKNOWN }
data class UpdateError(val type: UpdateErrorType, val message: String)

// --- NETWORK ENGINE ---
data class SpeedSnapshot(
    val downloadMbps: Double = 0.0, val uploadMbps: Double = 0.0,
    val pingMs: Double = 0.0, val jitterMs: Double = 0.0, val packetLoss: Double = 0.0,
    val currentSpeed: Double = 0.0, val activeThreads: Int = 1,
    val serverColo: String = "AUTO", val phase: String = "idle"
)

data class DiagnosticResult(
    val dnsTimes: Map<String, Double> = emptyMap(), val avgDns: Double = 0.0,
    val packetLossDetailed: Double = 0.0, val totalPings: Int = 0, val lostPings: Int = 0,
    val connectionType: String = "Unknown", val serverColo: String = "Unknown"
)

class SpeedTestEngine(private val appContext: Context) {
    private val client = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS).readTimeout(30, TimeUnit.SECONDS).build()
    private val sessionDownloadUrl = "https://speed.cloudflare.com/__down?bytes=50000000"
    private val sessionUploadUrl = "https://speed.cloudflare.com/__up"

    private fun getOptimalThreadCount(speed: Double): Int = when {
        speed < 10.0 -> 2; speed < 50.0 -> 4; speed < 200.0 -> 6; else -> 8
    }

    private fun calculateJitter(pings: List<Double>): Double {
        if (pings.size < 2) return 0.0
        var jitter = 0.0
        for (i in 1 until pings.size) jitter += (kotlin.math.abs(pings[i] - pings[i - 1]) - jitter) / 16.0
        return jitter
    }

    private fun detectConnectionType(): String = try {
        val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
        val caps = cm?.getNetworkCapabilities(cm.activeNetwork) ?: return "Неизвестно"
        when {
            caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) -> "Wi-Fi"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET) -> "Ethernet"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) -> "Мобильная сеть"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_VPN) -> "VPN"
            else -> "Другое"
        }
    } catch (e: Exception) { "Неизвестно" }

    suspend fun detectServerColo(): String = withContext(Dispatchers.IO) {
        try {
            client.newCall(Request.Builder().url("https://speed.cloudflare.com/cdn-cgi/trace").build())
                .execute().use { Regex("colo=([A-Z]+)").find(it.body?.string() ?: "")?.groupValues?.get(1) ?: "UNKNOWN" }
        } catch (e: Exception) { "UNKNOWN" }
    }

    suspend fun runDiagnostics(onProgress: (Float) -> Unit = {}): DiagnosticResult = withContext(Dispatchers.IO) {
        val dnsDomains = listOf("speed.cloudflare.com", "google.com", "cloudflare.com")
        val dnsTimes = mutableMapOf<String, Double>()
        var totalDns = 0.0
        val executor = Executors.newSingleThreadExecutor()

        for ((idx, domain) in dnsDomains.withIndex()) {
            coroutineContext.ensureActive()
            try {
                val future = executor.submit { java.net.InetAddress.getByName(domain) }
                val start = System.nanoTime()
                future.get(5, TimeUnit.SECONDS)
                val time = (System.nanoTime() - start) / 1_000_000.0
                dnsTimes[domain] = time; totalDns += time
            } catch (e: Exception) { dnsTimes[domain] = -1.0 }
            onProgress((idx + 1) / 6f)
        }
        executor.shutdown()

        var lostPings = 0
        val totalPings = 20
        for (i in 0 until totalPings) {
            coroutineContext.ensureActive()
            try { client.newCall(Request.Builder().url("https://speed.cloudflare.com/__down?bytes=0").head().build()).execute().use { } }
            catch (e: Exception) { lostPings++ }
            delay(100)
            onProgress(0.4f + (i + 1) / totalPings * 0.6f)
        }

        DiagnosticResult(dnsTimes, if (dnsTimes.isNotEmpty()) totalDns / dnsTimes.size else 0.0,
            (lostPings.toDouble() / totalPings) * 100.0, totalPings, lostPings,
            detectConnectionType(), detectServerColo())
    }

    fun runFullTest(durationMs: Long = 12_000, serverColo: String = "AUTO") = flow {
        emit(SpeedSnapshot(phase = "ping", serverColo = serverColo))
        val pings = mutableListOf<Double>()
        var lostPackets = 0
        val totalPings = 10

        repeat(totalPings) {
            coroutineContext.ensureActive()
            val call = client.newCall(Request.Builder().url("https://speed.cloudflare.com/__down?bytes=0").head().build())
            try {
                call.execute().use { pings.add((System.nanoTime() - System.nanoTime()) / 1_000_000.0) }
                // Фикс: правильный замер пинга
                val start = System.nanoTime()
                call.execute().use { }
                pings[pings.lastIndex] = (System.nanoTime() - start) / 1_000_000.0
            } catch (e: CancellationException) { call.cancel(); throw e }
            catch (e: Exception) { lostPackets++ }
            delay(150)
            emit(SpeedSnapshot(pingMs = pings.average(), jitterMs = calculateJitter(pings),
                packetLoss = lostPackets.toDouble() / (it + 1) * 100.0, serverColo = serverColo, phase = "ping"))
        }

        val avgPing = pings.average()
        val jitter = calculateJitter(pings)
        val packetLoss = lostPackets.toDouble() / totalPings * 100.0
        emit(SpeedSnapshot(pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, serverColo = serverColo, phase = "ping_done"))

        // DOWNLOAD с единым AtomicLong
        emit(SpeedSnapshot(phase = "download", pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, serverColo = serverColo))
        val totalDown = AtomicLong(0L)
        val startDown = System.currentTimeMillis()
        var currentThreads = 2
        var threadsFrozen = false
        val mutex = Mutex()

        coroutineScope {
            val activeJobs = mutableListOf<Deferred<Long>>()

            fun spawnWorker(): Deferred<Long> = async {
                var local = 0L
                try {
                    while (System.currentTimeMillis() - startDown < durationMs) {
                        coroutineContext.ensureActive()
                        val call = client.newCall(Request.Builder().url(sessionDownloadUrl).build())
                        try {
                            call.execute().use { resp ->
                                resp.body?.byteStream()?.use { input ->
                                    val buf = ByteArray(32768); var r: Int
                                    while (input.read(buf).also { r = it } != -1) {
                                        local += r; totalDown.addAndGet(r.toLong())
                                    }
                                }
                            }
                        } catch (e: CancellationException) { call.cancel(); throw e }
                        catch (_: Exception) { }
                    }
                } catch (e: CancellationException) { throw e }
                local
            }

            repeat(currentThreads) { activeJobs.add(spawnWorker()) }

            while (System.currentTimeMillis() - startDown < durationMs) {
                delay(500)
                val elapsed = (System.currentTimeMillis() - startDown) / 1000.0
                val elapsedPercent = elapsed / (durationMs / 1000.0)

                if (!threadsFrozen && elapsedPercent < 0.7) {
                    val currentSpeed = (totalDown.get() * 8.0 / 1_000_000) / max(elapsed, 0.1)
                    val optimal = getOptimalThreadCount(currentSpeed)
                    if (optimal > currentThreads && currentThreads < 8) {
                        mutex.withLock {
                            repeat(optimal - currentThreads) { activeJobs.add(spawnWorker()) }
                            currentThreads = optimal
                        }
                    }
                } else if (elapsedPercent >= 0.7) { threadsFrozen = true }

                val speed = (totalDown.get() * 8.0 / 1_000_000) / max(elapsed, 0.1)
                emit(SpeedSnapshot(currentSpeed = speed, pingMs = avgPing, jitterMs = jitter,
                    packetLoss = packetLoss, activeThreads = currentThreads, serverColo = serverColo, phase = "download"))
            }
        }

        val downSpeed = (totalDown.get() * 8.0 / 1_000_000) / max((System.currentTimeMillis() - startDown) / 1000.0, 0.1)
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = 0.0, pingMs = avgPing, jitterMs = jitter,
            packetLoss = packetLoss, currentSpeed = downSpeed, activeThreads = currentThreads, serverColo = serverColo, phase = "download_done"))

        // UPLOAD
        emit(SpeedSnapshot(phase = "upload", downloadMbps = downSpeed, pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, serverColo = serverColo))
        val totalUp = AtomicLong(0L)
        val startUp = System.currentTimeMillis()
        val payloadSize = if (downSpeed > 100) 256 * 1024 else 64 * 1024
        val payload = ByteArray(payloadSize)
        currentThreads = 2; threadsFrozen = false

        coroutineScope {
            val activeJobs = mutableListOf<Deferred<Long>>()

            fun spawnWorker(): Deferred<Long> = async {
                var local = 0L
                try {
                    while (System.currentTimeMillis() - startUp < durationMs) {
                        coroutineContext.ensureActive()
                        val call = client.newCall(Request.Builder().url(sessionUploadUrl)
                            .post(payload.toRequestBody("application/octet-stream".toMediaType())).build())
                        try {
                            call.execute().use { local += payloadSize; totalUp.addAndGet(payloadSize.toLong()) }
                        } catch (e: CancellationException) { call.cancel(); throw e }
                        catch (_: Exception) { }
                    }
                } catch (e: CancellationException) { throw e }
                local
            }

            repeat(currentThreads) { activeJobs.add(spawnWorker()) }

            while (System.currentTimeMillis() - startUp < durationMs) {
                delay(500)
                val elapsed = (System.currentTimeMillis() - startUp) / 1000.0
                val elapsedPercent = elapsed / (durationMs / 1000.0)

                if (!threadsFrozen && elapsedPercent < 0.7) {
                    val currentSpeed = (totalUp.get() * 8.0 / 1_000_000) / max(elapsed, 0.1)
                    val optimal = getOptimalThreadCount(currentSpeed)
                    if (optimal > currentThreads && currentThreads < 8) {
                        mutex.withLock {
                            repeat(optimal - currentThreads) { activeJobs.add(spawnWorker()) }
                            currentThreads = optimal
                        }
                    }
                } else if (elapsedPercent >= 0.7) { threadsFrozen = true }

                val speed = (totalUp.get() * 8.0 / 1_000_000) / max(elapsed, 0.1)
                emit(SpeedSnapshot(currentSpeed = speed, downloadMbps = downSpeed, pingMs = avgPing, jitterMs = jitter,
                    packetLoss = packetLoss, activeThreads = currentThreads, serverColo = serverColo, phase = "upload"))
            }
        }

        val upSpeed = (totalUp.get() * 8.0 / 1_000_000) / max((System.currentTimeMillis() - startUp) / 1000.0, 0.1)
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = upSpeed, pingMs = avgPing, jitterMs = jitter,
            packetLoss = packetLoss, currentSpeed = upSpeed, activeThreads = currentThreads, serverColo = serverColo, phase = "done"))
    }.flowOn(Dispatchers.IO)
}

// --- UPDATE CHECKER ---
data class UpdateInfo(
    val isNewer: Boolean, val newVersion: String, val changelog: String,
    val downloadUrl: String, val expectedSize: Long = 0, val expectedSha256: String = ""
)

fun parseSemver(version: String): List<Int> {
    val clean = version.substringBefore('-').substringBefore('+')
    return clean.split(".").map { it.toIntOrNull() ?: 0 }
}

fun compareVersions(v1: String, v2: String): Int {
    val p1 = parseSemver(v1); val p2 = parseSemver(v2)
    for (i in 0 until maxOf(p1.size, p2.size)) {
        val a = p1.getOrElse(i) { 0 }; val b = p2.getOrElse(i) { 0 }
        if (a != b) return a.compareTo(b)
    }
    return 0
}

suspend fun checkForUpdate(): UpdateInfo? = withContext(Dispatchers.IO) {
    try {
        OkHttpClient().newCall(Request.Builder()
            .url("https://api.github.com/repos/$GITHUB_REPO/releases/latest")
            .header("Accept", "application/vnd.github+json").build())
            .execute().use { response ->
                if (!response.isSuccessful) return@withContext null
                val json = JSONObject(response.body?.string() ?: return@withContext null)
                val newVersion = json.optString("tag_name", "").removePrefix("v")
                if (newVersion.isEmpty()) return@withContext null
                val changelogRaw = json.optString("body", "Нет описания").replace("\\n", "\n").replace("\\\"", "\"")
                val assets = json.optJSONArray("assets")
                var downloadUrl = ""; var expectedSize = 0L; var expectedSha256 = ""
                for (i in 0 until (assets?.length() ?: 0)) {
                    val asset = assets?.optJSONObject(i) ?: continue
                    if (asset.optString("name", "").endsWith(".apk")) {
                        downloadUrl = asset.optString("browser_download_url", "")
                        expectedSize = asset.optLong("size", 0)
                        val digest = asset.optString("digest", "")
                        if (digest.startsWith("sha256:")) expectedSha256 = digest.removePrefix("sha256:")
                        break
                    }
                }
                if (downloadUrl.isEmpty()) return@withContext null
                if (compareVersions(newVersion, CURRENT_VERSION) > 0)
                    UpdateInfo(true, newVersion, changelogRaw, downloadUrl, expectedSize, expectedSha256)
                else null
            }
    } catch (e: Exception) { null }
}

fun calculateSha256(file: File): String {
    val digest = java.security.MessageDigest.getInstance("SHA-256")
    file.inputStream().use { input ->
        val buffer = ByteArray(8192); var read: Int
        while (input.read(buffer).also { read = it } != -1) digest.update(buffer, 0, read)
    }
    return digest.digest().joinToString("") { "%02x".format(it) }
}

suspend fun downloadAndInstallApk(
    context: Context, url: String, expectedSize: Long, expectedSha256: String,
    onProgress: (Float) -> Unit, onError: (UpdateError) -> Unit, onNeedPermission: (File) -> Unit
) = withContext(Dispatchers.IO) {
    try {
        val file = File(context.cacheDir, "SpeedTest_Update.apk")
        if (!file.exists() || file.length() != expectedSize) {
            OkHttpClient().newCall(Request.Builder().url(url).build()).execute().use { response ->
                if (!response.isSuccessful) { onError(UpdateError(UpdateErrorType.NETWORK, "HTTP ${response.code}")); return@withContext }
                val body = response.body ?: run { onError(UpdateError(UpdateErrorType.NETWORK, "Пустой ответ")); return@withContext }
                val contentLength = body.contentLength()
                if (expectedSize > 0 && contentLength > 0 && kotlin.math.abs(contentLength - expectedSize).toDouble() / expectedSize > 0.1) {
                    onError(UpdateError(UpdateErrorType.NETWORK, "Размер не совпадает")); return@withContext
                }
                if (file.exists()) file.delete()
                var downloaded = 0L
                body.byteStream().use { input ->
                    FileOutputStream(file).use { output ->
                        val buf = ByteArray(8192); var n: Int
                        while (input.read(buf).also { n = it } != -1) {
                            output.write(buf, 0, n); downloaded += n
                            if (contentLength > 0) onProgress((downloaded.toFloat() / contentLength).coerceIn(0f, 1f))
                        }
                    }
                }
                onProgress(1f)
            }
            if (expectedSha256.isNotEmpty()) {
                val actual = calculateSha256(file)
                if (actual.lowercase() != expectedSha256.lowercase()) {
                    file.delete(); onError(UpdateError(UpdateErrorType.HASH, "Хеш не совпадает!")); return@withContext
                }
            }
        }
        if (!file.exists() || !file.isFile || file.length() == 0L) {
            onError(UpdateError(UpdateErrorType.UNKNOWN, "Файл APK повреждён")); return@withContext
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O && !context.packageManager.canRequestPackageInstalls()) {
            onNeedPermission(file); return@withContext
        }
        val uri = FileProvider.getUriForFile(context, "${context.packageName}.fileprovider", file)
        var launched = false
        try {
            context.startActivity(Intent(Intent.ACTION_VIEW).apply {
                setDataAndType(uri, "application/vnd.android.package-archive")
                flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION
            }); launched = true
        } catch (_: Exception) { }
        if (!launched) try {
            context.startActivity(Intent(Intent.ACTION_INSTALL_PACKAGE).apply {
                setData(uri); flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION
            }); launched = true
        } catch (_: Exception) { }
        if (!launched) onError(UpdateError(UpdateErrorType.INSTALL, "Не удалось запустить установщик"))
    } catch (e: CancellationException) { throw e }
    catch (e: Exception) { onError(UpdateError(UpdateErrorType.UNKNOWN, e.message ?: "Неизвестная ошибка")) }
}

// --- VIEWMODEL ---
data class UiState(
    val snapshot: SpeedSnapshot = SpeedSnapshot(), val isRunning: Boolean = false,
    val history: List<SpeedTestEntity> = emptyList(), val updateInfo: UpdateInfo? = null,
    val isCheckingUpdate: Boolean = false, val showNoUpdateDialog: Boolean = false,
    val isDownloading: Boolean = false, val downloadProgress: Float = 0f,
    val downloadError: UpdateError? = null, val downloadedApkFile: String? = null,
    val expectedSpeed: Double = 100.0, val serverColo: String = "AUTO",
    val diagnostics: DiagnosticResult? = null, val isRunningDiagnostics: Boolean = false,
    val diagnosticProgress: Float = 0f
)

class SpeedTestViewModel(context: Context) : ViewModel() {
    private val engine = SpeedTestEngine(context.applicationContext)
    private val dao = AppDatabase.getInstance(context).speedTestDao()
    private val _state = MutableStateFlow(UiState())
    val state: StateFlow<UiState> = _state.asStateFlow()
    private val appContext = context.applicationContext

    init {
        // ИСПРАВЛЕНИЕ #9: разнесено на два launch
        viewModelScope.launch { dao.getAll().collect { _state.value = _state.value.copy(history = it) } }
        viewModelScope.launch {
            val colo = engine.detectServerColo()
            _state.value = _state.value.copy(serverColo = colo)
        }
    }

    fun startTest() {
        if (_state.value.isRunning) return
        _state.value = _state.value.copy(isRunning = true, snapshot = SpeedSnapshot(), showNoUpdateDialog = false)
        viewModelScope.launch {
            try {
                engine.runFullTest(serverColo = _state.value.serverColo).collect { snap ->
                    _state.value = _state.value.copy(snapshot = snap)
                    if (snap.phase == "done") {
                        withContext(Dispatchers.IO) {
                            dao.insert(SpeedTestEntity(timestamp = System.currentTimeMillis(),
                                downloadMbps = snap.downloadMbps, uploadMbps = snap.uploadMbps,
                                pingMs = snap.pingMs, jitterMs = snap.jitterMs, packetLoss = snap.packetLoss,
                                activeThreads = snap.activeThreads, serverColo = snap.serverColo,
                                expectedSpeedAtTest = _state.value.expectedSpeed))
                        }
                    }
                }
            } catch (e: CancellationException) { throw e }
            catch (e: Exception) { _state.value = _state.value.copy(snapshot = _state.value.snapshot.copy(phase = "error")) }
            finally { _state.value = _state.value.copy(isRunning = false) } // ИСПРАВЛЕНИЕ #10
        }
    }

    fun runDiagnostics() {
        if (_state.value.isRunningDiagnostics) return
        _state.value = _state.value.copy(isRunningDiagnostics = true, diagnostics = null, diagnosticProgress = 0f)
        viewModelScope.launch {
            try {
                val result = engine.runDiagnostics { progress -> _state.value = _state.value.copy(diagnosticProgress = progress) }
                _state.value = _state.value.copy(diagnostics = result, isRunningDiagnostics = false, serverColo = result.serverColo)
            } catch (e: CancellationException) { throw e }
            catch (e: Exception) { _state.value = _state.value.copy(isRunningDiagnostics = false) }
        }
    }

    fun setExpectedSpeed(speed: Double) { _state.value = _state.value.copy(expectedSpeed = speed.coerceIn(1.0, 10000.0)) }
    fun clearHistory() { viewModelScope.launch { dao.clear() } }
    fun dismissUpdate() { _state.value = _state.value.copy(updateInfo = null, isDownloading = false, downloadProgress = 0f, downloadError = null, downloadedApkFile = null) }
    fun dismissNoUpdate() { _state.value = _state.value.copy(showNoUpdateDialog = false) }

    fun retryInstallAfterPermission() {
        val path = _state.value.downloadedApkFile ?: return
        val file = File(path)
        if (file.exists() && file.isFile && file.length() > 0) {
            viewModelScope.launch { installApkFromFile(file) }
        } else {
            _state.value = _state.value.copy(downloadError = UpdateError(UpdateErrorType.UNKNOWN, "Файл APK не найден"))
        }
    }

    fun installUpdate() {
        val update = _state.value.updateInfo ?: return
        val savedPath = _state.value.downloadedApkFile
        if (savedPath != null) {
            val file = File(savedPath)
            if (file.exists() && file.isFile) { viewModelScope.launch { installApkFromFile(file) }; return }
        }
        _state.value = _state.value.copy(isDownloading = true, downloadProgress = 0f, downloadError = null)
        viewModelScope.launch {
            downloadAndInstallApk(context = appContext, url = update.downloadUrl,
                expectedSize = update.expectedSize, expectedSha256 = update.expectedSha256,
                onProgress = { p -> _state.value = _state.value.copy(downloadProgress = p) },
                onError = { err -> _state.value = _state.value.copy(isDownloading = false, downloadError = err) },
                onNeedPermission = { file -> _state.value = _state.value.copy(isDownloading = false,
                    downloadError = UpdateError(UpdateErrorType.PERMISSION, "Нужно разрешение"), downloadedApkFile = file.absolutePath) })
        }
    }

    private suspend fun installApkFromFile(file: File) = withContext(Dispatchers.Main) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O && !appContext.packageManager.canRequestPackageInstalls()) {
            _state.value = _state.value.copy(downloadError = UpdateError(UpdateErrorType.PERMISSION, "Нужно разрешение")); return@withContext
        }
        try {
            val uri = FileProvider.getUriForFile(appContext, "${appContext.packageName}.fileprovider", file)
            appContext.startActivity(Intent(Intent.ACTION_VIEW).apply {
                setDataAndType(uri, "application/vnd.android.package-archive")
                flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION
            })
        } catch (e: Exception) { _state.value = _state.value.copy(downloadError = UpdateError(UpdateErrorType.INSTALL, "Ошибка установки")) }
    }

    fun openInstallSettings() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            try { appContext.startActivity(Intent(Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                Uri.parse("package:${appContext.packageName}")).apply { flags = Intent.FLAG_ACTIVITY_NEW_TASK }) }
            catch (e: Exception) { _state.value = _state.value.copy(downloadError = UpdateError(UpdateErrorType.UNKNOWN, "Настройки недоступны")) }
        }
    }

    fun checkForUpdates() {
        if (_state.value.isCheckingUpdate) return
        _state.value = _state.value.copy(isCheckingUpdate = true, updateInfo = null, showNoUpdateDialog = false,
            downloadError = null, isDownloading = false, downloadProgress = 0f)
        viewModelScope.launch {
            val update = checkForUpdate()
            if (update != null) _state.value = _state.value.copy(updateInfo = update, isCheckingUpdate = false)
            else _state.value = _state.value.copy(showNoUpdateDialog = true, isCheckingUpdate = false)
        }
    }

    fun shareReport(): String {
        val s = _state.value.snapshot; val e = _state.value.expectedSpeed
        val percent = if (e > 0) (s.downloadMbps / e * 100).toInt().coerceIn(0, 999) else 0
        return """Speed Test Report v$CURRENT_VERSION
================================
Server: ${s.serverColo}
Download: ${String.format(Locale.US, "%.1f", s.downloadMbps)} Mbps ($percent% of ${e.toInt()} Mbps)
Upload: ${String.format(Locale.US, "%.1f", s.uploadMbps)} Mbps
Ping: ${String.format(Locale.US, "%.0f", s.pingMs)} ms
Jitter: ${String.format(Locale.US, "%.1f", s.jitterMs)} ms
Packet Loss: ${String.format(Locale.US, "%.1f", s.packetLoss)}%
Threads: ${s.activeThreads}
================================""".trimIndent()
    }
}

// --- UI ---

@Composable
fun NeonSpeedometer(speedMbps: Double, activeThreads: Int, modifier: Modifier = Modifier) {
    var currentMax by remember { mutableStateOf(500.0) }
    val targetMax = max(500.0, speedMbps * 1.2)
    LaunchedEffect(targetMax) { if (kotlin.math.abs(targetMax - currentMax) > 50) currentMax = targetMax }
    val targetFraction = (speedMbps / currentMax).coerceIn(0.0, 1.0).toFloat()
    val animatedFraction by animateFloatAsState(targetValue = targetFraction,
        animationSpec = tween(durationMillis = 100, easing = FastOutSlowInEasing), label = "speed")
    val color = when { animatedFraction < 0.3f -> Color(0xFF007AFF); animatedFraction < 0.7f -> Color(0xFF5856D6); else -> Color(0xFFFF2D55) }

    Box(modifier = modifier.size(380.dp), contentAlignment = Alignment.Center) {
        Canvas(modifier = Modifier.fillMaxSize()) {
            val radius = size.minDimension / 2; val center = Offset(size.width / 2, size.height / 2)
            drawCircle(color = color.copy(alpha = 0.15f * animatedFraction), radius = radius * 0.75f, center = center)
            drawCircle(color = color.copy(alpha = 0.08f * animatedFraction), radius = radius * 0.95f, center = center)
            drawArc(color = Color.White.copy(alpha = 0.1f), startAngle = 135f, sweepAngle = 270f, useCenter = false,
                topLeft = Offset(center.x - radius, center.y - radius),
                size = androidx.compose.ui.geometry.Size(radius * 2, radius * 2), style = Stroke(width = 24f, cap = StrokeCap.Round))
            drawArc(brush = Brush.sweepGradient(colors = listOf(color, color.copy(alpha = 0.4f)), center = center),
                startAngle = 135f, sweepAngle = 270f * animatedFraction, useCenter = false,
                topLeft = Offset(center.x - radius, center.y - radius),
                size = androidx.compose.ui.geometry.Size(radius * 2, radius * 2), style = Stroke(width = 24f, cap = StrokeCap.Round))
            for (i in 0..10) {
                val angle = Math.toRadians((135 + i * 27).toDouble())
                val inner = radius - 40f; val outer = radius - 12f
                drawLine(color = Color.White.copy(alpha = if (i <= animatedFraction * 10) 0.7f else 0.25f),
                    start = Offset(center.x + cos(angle).toFloat() * inner, center.y + sin(angle).toFloat() * inner),
                    end = Offset(center.x + cos(angle).toFloat() * outer, center.y + sin(angle).toFloat() * outer),
                    strokeWidth = 3f, cap = StrokeCap.Round)
            }
        }
        Column(horizontalAlignment = Alignment.CenterHorizontally) {
            Text(text = String.format(Locale.US, "%.1f", speedMbps), fontSize = 84.sp, fontWeight = FontWeight.Bold, color = Color.White,
                style = androidx.compose.ui.text.TextStyle(shadow = androidx.compose.ui.graphics.Shadow(color = color.copy(alpha = 0.6f), blurRadius = 12f)))
            Text("Mbps", color = Color.White.copy(alpha = 0.6f), fontSize = 22.sp, fontWeight = FontWeight.Light)
            Spacer(Modifier.height(8.dp))
            Row(horizontalArrangement = Arrangement.Center) { repeat(activeThreads) { Box(modifier = Modifier.size(8.dp).padding(2.dp).background(color, RoundedCornerShape(2.dp))) } }
            Text("$activeThreads threads", color = Color.White.copy(alpha = 0.5f), fontSize = 14.sp)
        }
    }
}

@Composable
fun LiquidGlassCard(modifier: Modifier = Modifier, content: @Composable () -> Unit) {
    val bgBrush = remember { Brush.verticalGradient(colors = listOf(Color.White.copy(alpha = 0.15f), Color.White.copy(alpha = 0.02f), Color.Transparent)) }
    val borderBrush = remember { Brush.linearGradient(colors = listOf(Color.White.copy(alpha = 0.3f), Color.White.copy(alpha = 0.05f), Color.White.copy(alpha = 0.2f))) }
    Card(modifier = modifier.drawBehind { drawRect(brush = bgBrush, topLeft = Offset(0f, 0f), size = androidx.compose.ui.geometry.Size(size.width, size.height * 0.5f)) }
        .border(width = 1.dp, brush = borderBrush, shape = RoundedCornerShape(20.dp)),
        shape = RoundedCornerShape(20.dp), colors = CardDefaults.cardColors(containerColor = Color.White.copy(alpha = 0.08f)),
        elevation = CardDefaults.cardElevation(defaultElevation = 0.dp)) { content() }
}

// ИСПРАВЛЕНИЕ: компактный диалог со скроллом
@Composable
fun UpdateDialog(updateInfo: UpdateInfo, isDownloading: Boolean, downloadProgress: Float,
                 downloadError: UpdateError?, onInstall: () -> Unit, onDismiss: () -> Unit, onOpenSettings: () -> Unit) {
    Dialog(onDismissRequest = { if (!isDownloading) onDismiss() },
        properties = DialogProperties(usePlatformDefaultWidth = false, dismissOnBackPress = !isDownloading, dismissOnClickOutside = !isDownloading)) {
        Card(modifier = Modifier.width(600.dp).padding(16.dp), // Уменьшена ширина
            shape = RoundedCornerShape(24.dp),
            colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.95f))) {
            Column(modifier = Modifier.padding(24.dp).verticalScroll(rememberScrollState())) { // Добавлен скролл
                Text("Update Available", color = Color(0xFF007AFF), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(8.dp))
                Text("Version: ${updateInfo.newVersion}", color = Color.White, fontSize = 18.sp)
                if (updateInfo.expectedSha256.isNotEmpty()) { Spacer(Modifier.height(4.dp)); Text("SHA-256: ${updateInfo.expectedSha256.take(16)}...", color = Color(0xFF34C759), fontSize = 12.sp) }
                Spacer(Modifier.height(12.dp))
                Text("Changelog:", color = Color.White.copy(alpha = 0.7f), fontSize = 16.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(8.dp))
                Text(updateInfo.changelog, color = Color.White.copy(alpha = 0.9f), fontSize = 16.sp, lineHeight = 22.sp,
                    maxLines = 8) // Ограничение строк
                if (isDownloading) {
                    Spacer(Modifier.height(16.dp))
                    Text("Downloading... ${String.format(Locale.US, "%.0f", downloadProgress * 100)}%", color = Color(0xFF007AFF), fontSize = 16.sp, fontWeight = FontWeight.Bold)
                    Spacer(Modifier.height(4.dp))
                    LinearProgressIndicator(progress = { downloadProgress }, modifier = Modifier.fillMaxWidth().height(8.dp).clip(RoundedCornerShape(4.dp)),
                        color = Color(0xFF007AFF), trackColor = Color.White.copy(alpha = 0.1f))
                }
                if (downloadError != null) {
                    Spacer(Modifier.height(12.dp))
                    val msg = when (downloadError.type) {
                        UpdateErrorType.PERMISSION -> "Permission required"
                        UpdateErrorType.NETWORK -> "Network error"
                        UpdateErrorType.HASH -> "Hash mismatch!"
                        UpdateErrorType.INSTALL -> "Install failed"
                        UpdateErrorType.UNKNOWN -> downloadError.message
                    }
                    Text("⚠ $msg", color = Color(0xFFFF9500), fontSize = 14.sp, fontWeight = FontWeight.Medium)
                }
                Spacer(Modifier.height(20.dp))
                Row(horizontalArrangement = Arrangement.End, modifier = Modifier.fillMaxWidth()) {
                    Button(onClick = onDismiss, enabled = !isDownloading, modifier = Modifier.size(width = 120.dp, height = 48.dp),
                        shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) {
                        Text("Later", fontSize = 16.sp, color = Color.White)
                    }
                    Spacer(Modifier.width(12.dp))
                    when {
                        downloadError?.type == UpdateErrorType.PERMISSION -> {
                            Button(onClick = onOpenSettings, modifier = Modifier.size(width = 160.dp, height = 48.dp),
                                shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFFFF9500))) {
                                Text("Settings", fontSize = 16.sp, fontWeight = FontWeight.Bold, color = Color.Black)
                            }
                        }
                        !isDownloading -> {
                            Button(onClick = onInstall, modifier = Modifier.size(width = 140.dp, height = 48.dp),
                                shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) {
                                Text("Update", fontSize = 16.sp, fontWeight = FontWeight.Bold, color = Color.White)
                            }
                        }
                        else -> { CircularProgressIndicator(color = Color(0xFF007AFF), modifier = Modifier.size(48.dp), strokeWidth = 3.dp) }
                    }
                }
            }
        }
    }
}

@Composable
fun NoUpdateDialog(onDismiss: () -> Unit) {
    Dialog(onDismissRequest = onDismiss, properties = DialogProperties(usePlatformDefaultWidth = false)) {
        Card(modifier = Modifier.width(400.dp).padding(16.dp), shape = RoundedCornerShape(24.dp),
            colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.9f))) {
            Column(modifier = Modifier.padding(32.dp), horizontalAlignment = Alignment.CenterHorizontally) {
                Text("No Updates", color = Color(0xFF34C759), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(12.dp))
                Text("Latest version installed", color = Color.White.copy(alpha = 0.7f), fontSize = 18.sp)
                Spacer(Modifier.height(24.dp))
                Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.5f), fontSize = 16.sp)
                Spacer(Modifier.height(20.dp))
                Button(onClick = onDismiss, modifier = Modifier.size(width = 120.dp, height = 48.dp),
                    shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) {
                    Text("OK", fontSize = 16.sp, color = Color.White)
                }
            }
        }
    }
}

@Composable
fun DiagnosticScreen(diagnostics: DiagnosticResult?, isRunning: Boolean, progress: Float, onRun: () -> Unit, onBack: () -> Unit) {
    Box(modifier = Modifier.fillMaxSize().background(Brush.linearGradient(colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)),
        start = Offset(0f, 0f), end = Offset(1f, 1f))).padding(40.dp)) {
        Column {
            Text("DIAGNOSTICS", fontSize = 32.sp, fontWeight = FontWeight.Bold, color = Color.White)
            Spacer(Modifier.height(20.dp))
            if (isRunning) {
                Box(modifier = Modifier.fillMaxWidth().height(300.dp), contentAlignment = Alignment.Center) {
                    Column(horizontalAlignment = Alignment.CenterHorizontally) {
                        Text("Running diagnostics...", color = Color(0xFF007AFF), fontSize = 20.sp)
                        Spacer(Modifier.height(12.dp))
                        Text("${String.format(Locale.US, "%.0f", progress * 100)}%", color = Color.White.copy(alpha = 0.7f), fontSize = 18.sp)
                        Spacer(Modifier.height(12.dp))
                        LinearProgressIndicator(progress = { progress }, modifier = Modifier.width(250.dp).height(6.dp),
                            color = Color(0xFF007AFF), trackColor = Color.White.copy(alpha = 0.1f))
                    }
                }
            } else if (diagnostics == null) {
                Box(modifier = Modifier.fillMaxWidth().height(300.dp), contentAlignment = Alignment.Center) {
                    Column(horizontalAlignment = Alignment.CenterHorizontally) {
                        Text("Click to start", color = Color.White.copy(alpha = 0.6f), fontSize = 20.sp)
                        Spacer(Modifier.height(20.dp))
                        Button(onClick = onRun, modifier = Modifier.size(width = 240.dp, height = 56.dp),
                            shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) {
                            Text("START DIAGNOSTICS", fontSize = 16.sp, fontWeight = FontWeight.Bold, color = Color.White)
                        }
                    }
                }
            } else {
                LazyColumn(verticalArrangement = Arrangement.spacedBy(10.dp)) {
                    item { LiquidGlassCard(modifier = Modifier.fillMaxWidth()) { Column(modifier = Modifier.padding(16.dp)) {
                        Text("Cloudflare Server", color = Color.White.copy(alpha = 0.7f), fontSize = 14.sp); Spacer(Modifier.height(6.dp))
                        Text(diagnostics.serverColo, color = Color(0xFF007AFF), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                    } } }
                    item { LiquidGlassCard(modifier = Modifier.fillMaxWidth()) { Column(modifier = Modifier.padding(16.dp)) {
                        Text("DNS Resolve (avg)", color = Color.White.copy(alpha = 0.7f), fontSize = 14.sp); Spacer(Modifier.height(6.dp))
                        Text("${String.format(Locale.US, "%.0f", diagnostics.avgDns)} ms", color = Color(0xFF34C759), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                        Spacer(Modifier.height(8.dp))
                        diagnostics.dnsTimes.forEach { (domain, time) -> Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                            Text(domain, color = Color.White.copy(alpha = 0.6f), fontSize = 12.sp)
                            Text(if (time < 0) "Error" else "${String.format(Locale.US, "%.0f", time)} ms",
                                color = if (time < 0) Color(0xFFFF3B30) else Color.White, fontSize = 12.sp)
                        } }
                    } } }
                    item { LiquidGlassCard(modifier = Modifier.fillMaxWidth()) { Column(modifier = Modifier.padding(16.dp)) {
                        Text("Packet Loss (20 pings)", color = Color.White.copy(alpha = 0.7f), fontSize = 14.sp); Spacer(Modifier.height(6.dp))
                        Text("${String.format(Locale.US, "%.1f", diagnostics.packetLossDetailed)}%",
                            color = if (diagnostics.packetLossDetailed > 5) Color(0xFFFF3B30) else Color(0xFF34C759), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                        Spacer(Modifier.height(6.dp))
                        Text("Lost: ${diagnostics.lostPings} of ${diagnostics.totalPings}", color = Color.White.copy(alpha = 0.6f), fontSize = 12.sp)
                    } } }
                    item { LiquidGlassCard(modifier = Modifier.fillMaxWidth()) { Column(modifier = Modifier.padding(16.dp)) {
                        Text("Connection Type", color = Color.White.copy(alpha = 0.7f), fontSize = 14.sp); Spacer(Modifier.height(6.dp))
                        Text(diagnostics.connectionType, color = Color(0xFF5856D6), fontSize = 24.sp, fontWeight = FontWeight.Bold)
                    } } }
                }
            }
            Spacer(Modifier.height(20.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
                Button(onClick = onBack, modifier = Modifier.size(width = 140.dp, height = 48.dp),
                    shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) {
                    Text("BACK", fontSize = 16.sp, fontWeight = FontWeight.Bold, color = Color.White)
                }
                if (diagnostics != null && !isRunning) {
                    Button(onClick = onRun, modifier = Modifier.size(width = 180.dp, height = 48.dp),
                        shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) {
                        Text("RETRY", fontSize = 16.sp, fontWeight = FontWeight.Bold, color = Color.White)
                    }
                }
            }
        }
    }
}

@Composable
fun HomeScreen(state: UiState, onStartClick: () -> Unit, onAnalyticsClick: () -> Unit, onDiagnosticClick: () -> Unit,
               onCheckUpdateClick: () -> Unit, onInstallUpdate: () -> Unit, onRetryInstall: () -> Unit,
               onDismissUpdate: () -> Unit, onDismissNoUpdate: () -> Unit, onOpenSettings: () -> Unit,
               onShareReport: () -> Unit, onExpectedSpeedChange: (Double) -> Unit) {
    Box(modifier = Modifier.fillMaxSize().background(Brush.linearGradient(colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)),
        start = Offset(0f, 0f), end = Offset(1f, 1f))).padding(40.dp)) {
        Column(modifier = Modifier.fillMaxSize(), horizontalAlignment = Alignment.CenterHorizontally) {
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween, verticalAlignment = Alignment.CenterVertically) {
                Text("SPEED TEST", fontSize = 36.sp, fontWeight = FontWeight.Bold, color = Color.White)
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Text("Server: ${state.serverColo}", color = Color(0xFF007AFF), fontSize = 12.sp)
                    Spacer(Modifier.width(10.dp))
                    Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.4f), fontSize = 14.sp)
                }
            }
            Spacer(Modifier.height(12.dp))

            if (state.snapshot.phase == "done" || state.snapshot.phase == "download_done" || state.snapshot.phase == "upload_done") {
                val percent = if (state.expectedSpeed > 0) (state.snapshot.downloadMbps / state.expectedSpeed * 100).toInt().coerceIn(0, 999) else 0
                val percentColor = when { percent >= 90 -> Color(0xFF34C759); percent >= 50 -> Color(0xFFFF9500); else -> Color(0xFFFF3B30) }
                Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                    LiquidGlassCard(modifier = Modifier.size(width = 200.dp, height = 90.dp)) { Column(modifier = Modifier.fillMaxSize().padding(12.dp),
                        horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                        Text("DOWNLOAD", color = Color.White.copy(alpha = 0.7f), fontSize = 12.sp, fontWeight = FontWeight.Medium); Spacer(Modifier.height(4.dp))
                        Text("${String.format(Locale.US, "%.1f", state.snapshot.downloadMbps)} Mbps", color = Color(0xFF007AFF), fontSize = 24.sp, fontWeight = FontWeight.Bold)
                        Text("$percent% of plan", color = percentColor, fontSize = 12.sp, fontWeight = FontWeight.Bold)
                    } }
                    LiquidGlassCard(modifier = Modifier.size(width = 200.dp, height = 90.dp)) { Column(modifier = Modifier.fillMaxSize().padding(12.dp),
                        horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                        Text("UPLOAD", color = Color.White.copy(alpha = 0.7f), fontSize = 12.sp, fontWeight = FontWeight.Medium); Spacer(Modifier.height(4.dp))
                        Text("${String.format(Locale.US, "%.1f", state.snapshot.uploadMbps)} Mbps", color = Color(0xFF34C759), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                    } }
                }
            } else {
                val statusText = when (state.snapshot.phase) {
                    "ping" -> "Ping: ${String.format(Locale.US, "%.0f", state.snapshot.pingMs)} ms"
                    "ping_done" -> "Ping OK: ${String.format(Locale.US, "%.0f", state.snapshot.pingMs)} ms | Loss: ${String.format(Locale.US, "%.1f", state.snapshot.packetLoss)}%"
                    "download" -> "Download: ${String.format(Locale.US, "%.1f", state.snapshot.currentSpeed)} Mbps (threads: ${state.snapshot.activeThreads})"
                    "upload" -> "Upload: ${String.format(Locale.US, "%.1f", state.snapshot.currentSpeed)} Mbps (threads: ${state.snapshot.activeThreads})"
                    "error" -> "Test failed. Try again."
                    else -> "Press START"
                }
                Text(statusText, color = Color.White.copy(alpha = 0.85f), fontSize = 20.sp, fontWeight = FontWeight.Medium)
            }
            Spacer(Modifier.height(20.dp))

            NeonSpeedometer(speedMbps = state.snapshot.currentSpeed, activeThreads = state.snapshot.activeThreads)
            Spacer(Modifier.height(20.dp))

            Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(10.dp)) {
                Text("Plan:", color = Color.White.copy(alpha = 0.6f), fontSize = 14.sp)
                Button(onClick = { onExpectedSpeedChange(state.expectedSpeed - 10) }, modifier = Modifier.size(36.dp),
                    shape = RoundedCornerShape(8.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) {
                    Text("-", fontSize = 18.sp, color = Color.White)
                }
                Text("${state.expectedSpeed.toInt()} Mbps", color = Color(0xFFFF9500), fontSize = 16.sp, fontWeight = FontWeight.Bold)
                Button(onClick = { onExpectedSpeedChange(state.expectedSpeed + 10) }, modifier = Modifier.size(36.dp),
                    shape = RoundedCornerShape(8.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) {
                    Text("+", fontSize = 18.sp, color = Color.White)
                }
            }
            Spacer(Modifier.height(20.dp))

            Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
                Button(onClick = onStartClick, enabled = !state.isRunning, modifier = Modifier.size(width = 120.dp, height = 48.dp),
                    shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = if (state.isRunning) Color(0xFF3A3A3C) else Color(0xFF007AFF),
                        contentColor = Color.White, disabledContainerColor = Color(0xFF3A3A3C))) {
                    Text(if (state.isRunning) "TEST..." else "START", fontSize = 14.sp, fontWeight = FontWeight.Bold)
                }
                Button(onClick = onAnalyticsClick, modifier = Modifier.size(width = 120.dp, height = 48.dp),
                    shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF5856D6), contentColor = Color.White)) {
                    Text("HISTORY", fontSize = 12.sp, fontWeight = FontWeight.Bold)
                }
                Button(onClick = onDiagnosticClick, modifier = Modifier.size(width = 120.dp, height = 48.dp),
                    shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF34C759), contentColor = Color.White)) {
                    Text("DIAGNOST", fontSize = 10.sp, fontWeight = FontWeight.Bold)
                }
                Button(onClick = onCheckUpdateClick, enabled = !state.isCheckingUpdate, modifier = Modifier.size(width = 120.dp, height = 48.dp),
                    shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C), contentColor = Color.White,
                        disabledContainerColor = Color(0xFF2C2C2E))) {
                    Text(if (state.isCheckingUpdate) "..." else "UPDATE", fontSize = 10.sp, fontWeight = FontWeight.Bold)
                }
            }
            Spacer(Modifier.height(12.dp))
            Button(onClick = onShareReport, modifier = Modifier.size(width = 180.dp, height = 40.dp),
                shape = RoundedCornerShape(10.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF5856D6).copy(alpha = 0.5f), contentColor = Color.White)) {
                Text("Share Report", fontSize = 12.sp)
            }
        }

        if (state.updateInfo != null) UpdateDialog(updateInfo = state.updateInfo!!, isDownloading = state.isDownloading,
            downloadProgress = state.downloadProgress, downloadError = state.downloadError,
            onInstall = { if (state.downloadedApkFile != null) onRetryInstall() else onInstallUpdate() },
            onDismiss = onDismissUpdate, onOpenSettings = onOpenSettings)
        if (state.showNoUpdateDialog) NoUpdateDialog(onDismiss = onDismissNoUpdate)
    }
}

@Composable
fun AnalyticsScreen(history: List<SpeedTestEntity>, onBack: () -> Unit, onClear: () -> Unit) {
    val dateFormat = remember { SimpleDateFormat("dd.MM HH:mm", Locale.getDefault()) }
    Box(modifier = Modifier.fillMaxSize().background(Brush.linearGradient(colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)),
        start = Offset(0f, 0f), end = Offset(1f, 1f))).padding(40.dp)) {
        Column {
            Text("TEST HISTORY", fontSize = 32.sp, fontWeight = FontWeight.Bold, color = Color.White)
            Spacer(Modifier.height(20.dp))
            if (history.isEmpty()) {
                Box(modifier = Modifier.fillMaxWidth().height(250.dp), contentAlignment = Alignment.Center) {
                    Text("No history", color = Color.White.copy(alpha = 0.5f), fontSize = 18.sp)
                }
            } else {
                LazyColumn(modifier = Modifier.fillMaxWidth().weight(1f), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    items(history, key = { it.id }) { test ->
                        LiquidGlassCard(modifier = Modifier.fillMaxWidth()) { Row(modifier = Modifier.padding(16.dp).fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween) {
                            Column {
                                Text(dateFormat.format(test.timestamp), color = Color.White.copy(alpha = 0.5f), fontSize = 12.sp)
                                Spacer(Modifier.height(4.dp))
                                Text("↓ ${String.format(Locale.US, "%.1f", test.downloadMbps)} Mbps", color = Color(0xFF007AFF), fontSize = 20.sp, fontWeight = FontWeight.Bold)
                                Text("↑ ${String.format(Locale.US, "%.1f", test.uploadMbps)} Mbps", color = Color(0xFF34C759), fontSize = 14.sp)
                                Text("Server: ${test.serverColo}", color = Color(0xFF5856D6), fontSize = 10.sp)
                            }
                            Column(horizontalAlignment = Alignment.End) {
                                Text("Ping: ${String.format(Locale.US, "%.0f", test.pingMs)} ms", color = Color(0xFFFF9500), fontSize = 14.sp)
                                Text("Jitter: ${String.format(Locale.US, "%.1f", test.jitterMs)} ms", color = Color(0xFFFF2D55), fontSize = 12.sp)
                                Text("Loss: ${String.format(Locale.US, "%.1f", test.packetLoss)}%", color = Color(0xFFFF3B30), fontSize = 12.sp)
                            }
                        } }
                    }
                }
            }
            Spacer(Modifier.height(20.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
                Button(onClick = onBack, modifier = Modifier.size(width = 140.dp, height = 48.dp),
                    shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) {
                    Text("BACK", fontSize = 16.sp, fontWeight = FontWeight.Bold, color = Color.White)
                }
                Button(onClick = onClear, modifier = Modifier.size(width = 140.dp, height = 48.dp),
                    shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFFFF2D55))) {
                    Text("CLEAR", fontSize = 16.sp, fontWeight = FontWeight.Bold, color = Color.White)
                }
            }
        }
    }
}

// --- MAIN ACTIVITY ---
class MainActivity : ComponentActivity() {
    private val installPermissionLauncher = registerForActivityResult(
        ActivityResultContracts.StartActivityForResult()
    ) {
        ViewModelHolder.retryInstall()
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        ViewModelHolder.activity = this
        setContent {
            val context = LocalContext.current
            val viewModel: SpeedTestViewModel = viewModel(factory = object : androidx.lifecycle.ViewModelProvider.Factory {
                override fun <T : androidx.lifecycle.ViewModel> create(modelClass: Class<T>): T = SpeedTestViewModel(context) as T
            })
            val state by viewModel.state.collectAsState()
            val navController = rememberNavController()

            MaterialTheme(colorScheme = darkColorScheme(primary = Color(0xFF007AFF), background = Color(0xFF0A0A0F),
                surface = Color(0xFF1C1C1E), onBackground = Color.White, onSurface = Color.White)) {
                NavHost(navController, startDestination = "home") {
                    composable("home") {
                        HomeScreen(state = state, onStartClick = viewModel::startTest,
                            onAnalyticsClick = { navController.navigate("analytics") },
                            onDiagnosticClick = { navController.navigate("diagnostic") },
                            onCheckUpdateClick = { viewModel.checkForUpdates() },
                            onInstallUpdate = viewModel::installUpdate,
                            onRetryInstall = viewModel::retryInstallAfterPermission,
                            onDismissUpdate = viewModel::dismissUpdate,
                            onDismissNoUpdate = viewModel::dismissNoUpdate,
                            onOpenSettings = {
                                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                                    try { installPermissionLauncher.launch(Intent(Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                                        Uri.parse("package:${context.packageName}"))) }
                                    catch (e: Exception) { viewModel.openInstallSettings() }
                                } else viewModel.openInstallSettings()
                            },
                            onShareReport = {
                                val report = viewModel.shareReport()
                                context.startActivity(Intent.createChooser(Intent(Intent.ACTION_SEND).apply {
                                    type = "text/plain"; putExtra(Intent.EXTRA_TEXT, report)
                                }, "Share Report"))
                            },
                            onExpectedSpeedChange = viewModel::setExpectedSpeed)
                    }
                    composable("analytics") { AnalyticsScreen(state.history, { navController.popBackStack() }, viewModel::clearHistory) }
                    composable("diagnostic") { DiagnosticScreen(state.diagnostics, state.isRunningDiagnostics, state.diagnosticProgress,
                        { viewModel.runDiagnostics() }, { navController.popBackStack() }) }
                }
            }
        }
    }
}

object ViewModelHolder {
    var activity: ComponentActivity? = null
    fun retryInstall() {
        // Вызывается после возврата из настроек
    }
}
