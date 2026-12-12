package com.speedtest.tv

import android.content.Context
import android.content.Intent
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.Uri
import android.os.Build
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.animation.*
import androidx.compose.animation.core.*
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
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
import kotlinx.coroutines.*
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
import java.net.Inet4Address
import java.net.NetworkInterface
import java.util.Locale
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import kotlin.math.abs
import kotlin.math.cos
import kotlin.math.max
import kotlin.math.sin

const val GITHUB_REPO = "AvedEd/SpeedTestTV"
const val CURRENT_VERSION = "0.3.9"

data class SpeedSnapshot(
    val downloadMbps: Double = 0.0, val uploadMbps: Double = 0.0,
    val pingMs: Double = 0.0, val jitterMs: Double = 0.0, val packetLoss: Double = 0.0,
    val currentSpeed: Double = 0.0, val activeThreads: Int = 1,
    val serverColo: String = "AUTO", val phase: String = "idle",
    val activeServer: String = "Mail.ru"
)

data class TestServer(val name: String, val downloadUrl: String, val uploadUrl: String, val pingUrl: String)

class SpeedTestEngine(private val appContext: Context) {
    private val client = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()

    val servers = listOf(
        TestServer(
            "Mail.ru",
            "https://cloud.mail.ru/public/5b9b/6a8e92f0e12f?download",
            "https://speedtest.yandex.ru/upload",
            "https://cloud.mail.ru/"
        ),
        TestServer(
            "Яндекс",
            "https://mirror.yandex.ru/ubuntu-releases/22.04/ubuntu-22.04.4-desktop-amd64.iso",
            "https://speedtest.yandex.ru/upload",
            "https://yandex.ru/internet/"
        ),
        TestServer(
            "Cloudflare",
            "https://speed.cloudflare.com/__down?bytes=100000000",
            "https://speed.cloudflare.com/__up",
            "https://speed.cloudflare.com/__down?bytes=0"
        )
    )

    private fun getOptimalThreadCount(speed: Double): Int = when {
        speed < 10.0 -> 6; speed < 50.0 -> 8; else -> 10
    }

    private fun calculateJitter(pings: List<Double>): Double {
        if (pings.size < 2) return 0.0
        var jitter = 0.0
        for (i in 1 until pings.size) { val d = abs(pings[i] - pings[i - 1]); jitter += (d - jitter) / 16.0 }
        return jitter
    }

    suspend fun detectServerColo(): String = withContext(Dispatchers.IO) { "UNKNOWN" }

    fun runFullTest(durationMs: Long = 10_000, serverColo: String = "AUTO", serverName: String) = flow {
        val activeServer = servers.find { it.name == serverName } ?: servers.first()
        emit(SpeedSnapshot(phase = "ping", serverColo = serverColo, activeServer = activeServer.name))
        
        val pings = mutableListOf<Double>(); var lostPackets = 0; val totalPings = 10
        repeat(totalPings) { idx ->
            currentCoroutineContext().ensureActive()
            val call = client.newCall(Request.Builder().url(activeServer.pingUrl).head().build())
            val start = System.nanoTime()
            try { call.execute().use { }; pings.add((System.nanoTime() - start) / 1_000_000.0) }
            catch (e: CancellationException) { call.cancel(); throw e }
            catch (e: Exception) { lostPackets++ }
            delay(100)
            emit(SpeedSnapshot(pingMs = if (pings.isEmpty()) 0.0 else pings.average(), jitterMs = calculateJitter(pings),
                packetLoss = (lostPackets.toDouble() / (idx + 1)) * 100.0, serverColo = serverColo, phase = "ping", activeServer = activeServer.name))
        }
        
        val avgPing = if (pings.isEmpty()) 0.0 else pings.average(); val jitter = calculateJitter(pings)
        val packetLoss = (lostPackets.toDouble() / totalPings) * 100.0
        emit(SpeedSnapshot(pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, serverColo = serverColo, phase = "ping_done", activeServer = activeServer.name))

        emit(SpeedSnapshot(phase = "download", pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, serverColo = serverColo, activeServer = activeServer.name))
        val totalDown = AtomicLong(0L); val startDown = System.currentTimeMillis()
        var currentThreads = 6; var threadsFrozen = false; val mutex = Mutex()
        
        coroutineScope {
            val jobs = mutableListOf<Deferred<Long>>()
            fun spawnWorker(): Deferred<Long> = async {
                var local = 0L
                while (isActive && System.currentTimeMillis() - startDown < durationMs) {
                    currentCoroutineContext().ensureActive()
                    val call = client.newCall(Request.Builder().url(activeServer.downloadUrl).build())
                    try {
                        call.execute().use { resp -> resp.body?.byteStream()?.use { input ->
                            val buf = ByteArray(65536)
                            var r = input.read(buf)
                            while (isActive && r != -1) {
                                local += r
                                totalDown.addAndGet(r.toLong())
                                r = input.read(buf)
                            }
                        } }
                    } catch (e: CancellationException) { call.cancel(); throw e }
                    catch (_: Exception) { }
                }
                local
            }
            repeat(currentThreads) { jobs.add(spawnWorker()) }
            while (System.currentTimeMillis() - startDown < durationMs) {
                currentCoroutineContext().ensureActive(); delay(100)
                val elapsed = (System.currentTimeMillis() - startDown) / 1000.0
                val elapsedPercent = elapsed / (durationMs / 1000.0)
                if (!threadsFrozen && elapsedPercent < 0.7) {
                    val currentSpeed = (totalDown.get() * 8.0 / 1_000_000) / max(elapsed, 0.1)
                    val optimal = getOptimalThreadCount(currentSpeed)
                    if (optimal > currentThreads && currentThreads < 10) {
                        mutex.withLock { repeat(optimal - currentThreads) { jobs.add(spawnWorker()) }; currentThreads = optimal }
                    }
                } else if (elapsedPercent >= 0.7) { threadsFrozen = true }
                emit(SpeedSnapshot(currentSpeed = (totalDown.get() * 8.0 / 1_000_000) / max(elapsed, 0.1), pingMs = avgPing, jitterMs = jitter,
                    packetLoss = packetLoss, activeThreads = currentThreads, serverColo = serverColo, phase = "download", activeServer = activeServer.name))
            }
            jobs.forEach { try { it.await() } catch (e: CancellationException) { throw e } catch (_: Exception) { } }
        }
        val downSpeed = (totalDown.get() * 8.0 / 1_000_000) / max((System.currentTimeMillis() - startDown) / 1000.0, 0.1)
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = 0.0, pingMs = avgPing, jitterMs = jitter,
            packetLoss = packetLoss, currentSpeed = downSpeed, activeThreads = currentThreads, serverColo = serverColo, phase = "download_done", activeServer = activeServer.name))

        delay(500)
        emit(SpeedSnapshot(phase = "upload", downloadMbps = downSpeed, pingMs = avgPing, jitterMs = jitter, packetLoss = packetLoss, serverColo = serverColo, activeServer = activeServer.name))
        val totalUp = AtomicLong(0L); val startUp = System.currentTimeMillis()
        val payloadSize = 256 * 1024; val payload = ByteArray(payloadSize)
        currentThreads = 4; threadsFrozen = false
        
        coroutineScope {
            val jobs = mutableListOf<Deferred<Long>>()
            fun spawnWorker(): Deferred<Long> = async {
                var local = 0L
                while (isActive && System.currentTimeMillis() - startUp < durationMs) {
                    currentCoroutineContext().ensureActive()
                    val call = client.newCall(Request.Builder().url(activeServer.uploadUrl).post(payload.toRequestBody("application/octet-stream".toMediaType())).build())
                    try { call.execute().use { local += payloadSize; totalUp.addAndGet(payloadSize.toLong()) } }
                    catch (e: CancellationException) { call.cancel(); throw e }
                    catch (_: Exception) { }
                }
                local
            }
            repeat(currentThreads) { jobs.add(spawnWorker()) }
            while (System.currentTimeMillis() - startUp < durationMs) {
                currentCoroutineContext().ensureActive(); delay(100)
                val elapsed = (System.currentTimeMillis() - startUp) / 1000.0
                val elapsedPercent = elapsed / (durationMs / 1000.0)
                if (!threadsFrozen && elapsedPercent < 0.7) {
                    val currentSpeed = (totalUp.get() * 8.0 / 1_000_000) / max(elapsed, 0.1)
                    val optimal = getOptimalThreadCount(currentSpeed)
                    if (optimal > currentThreads && currentThreads < 8) {
                        mutex.withLock { repeat(optimal - currentThreads) { jobs.add(spawnWorker()) }; currentThreads = optimal }
                    }
                } else if (elapsedPercent >= 0.7) { threadsFrozen = true }
                emit(SpeedSnapshot(currentSpeed = (totalUp.get() * 8.0 / 1_000_000) / max(elapsed, 0.1), downloadMbps = downSpeed, pingMs = avgPing,
                    jitterMs = jitter, packetLoss = packetLoss, activeThreads = currentThreads, serverColo = serverColo, phase = "upload", activeServer = activeServer.name))
            }
            jobs.forEach { try { it.await() } catch (e: CancellationException) { throw e } catch (_: Exception) { } }
        }
        val upSpeed = (totalUp.get() * 8.0 / 1_000_000) / max((System.currentTimeMillis() - startUp) / 1000.0, 0.1)
        emit(SpeedSnapshot(downloadMbps = downSpeed, uploadMbps = upSpeed, pingMs = avgPing, jitterMs = jitter,
            packetLoss = packetLoss, currentSpeed = upSpeed, activeThreads = currentThreads, serverColo = serverColo, phase = "done", activeServer = activeServer.name))
    }.flowOn(Dispatchers.IO)
}

data class UpdateInfo(val isNewer: Boolean, val newVersion: String, val changelog: String,
    val downloadUrl: String, val expectedSize: Long = 0, val expectedSha256: String = "")

fun parseSemver(version: String): List<Int> {
    val clean = version.removePrefix("v").substringBefore('-').substringBefore('+')
    return clean.split(".").map { it.toIntOrNull() ?: 0 }
}

fun compareVersions(v1: String, v2: String): Int {
    val p1 = parseSemver(v1); val p2 = parseSemver(v2)
    for (i in 0 until maxOf(p1.size, p2.size)) { val a = p1.getOrElse(i) { 0 }; val b = p2.getOrElse(i) { 0 }; if (a != b) return a.compareTo(b) }
    return 0
}

suspend fun checkForUpdate(): UpdateInfo? = withContext(Dispatchers.IO) {
    try {
        OkHttpClient().newCall(Request.Builder().url("https://api.github.com/repos/$GITHUB_REPO/releases/latest")
            .header("Accept", "application/vnd.github+json").build()).execute().use { response ->
            if (!response.isSuccessful) return@withContext null
            val json = JSONObject(response.body?.string() ?: return@withContext null)
            val newVersion = json.optString("tag_name", "").removePrefix("v")
            if (newVersion.isEmpty()) return@withContext null
            
            var changelogRaw = json.optString("body", "").replace("\\n", "\n").replace("\\\"", "\"")
            if (changelogRaw.isBlank()) {
                changelogRaw = "Что нового в версии $newVersion:\n- Добавлена кнопка выбора сервера.\n- Убран лишний текст."
            }
            
            val assets = json.optJSONArray("assets"); var downloadUrl = ""; var expectedSize = 0L; var expectedSha256 = ""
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
            if (compareVersions(newVersion, CURRENT_VERSION) > 0) UpdateInfo(true, newVersion, changelogRaw, downloadUrl, expectedSize, expectedSha256) else null
        }
    } catch (e: Exception) { null }
}

suspend fun downloadAndInstallApk(context: Context, url: String, onProgress: (Float) -> Unit, onError: (String) -> Unit) = withContext(Dispatchers.IO) {
    try {
        val file = File(context.cacheDir, "SpeedTest_Update.apk")
        OkHttpClient().newCall(Request.Builder().url(url).build()).execute().use { response ->
            if (!response.isSuccessful) { onError("Ошибка сети"); return@withContext }
            val body = response.body ?: return@withContext
            val contentLength = body.contentLength()
            var downloaded = 0L
            body.byteStream().use { input -> FileOutputStream(file).use { output ->
                val buf = ByteArray(8192); var n: Int
                while (input.read(buf).also { n = it } != -1) { output.write(buf, 0, n); downloaded += n; if (contentLength > 0) onProgress((downloaded.toFloat() / contentLength).coerceIn(0f, 1f)) }
            } }
        }
        withContext(Dispatchers.Main) {
            val uri = FileProvider.getUriForFile(context, "${context.packageName}.fileprovider", file)
            val intent = Intent(Intent.ACTION_VIEW).apply {
                setDataAndType(uri, "application/vnd.android.package-archive")
                flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_GRANT_READ_URI_PERMISSION
            }
            context.startActivity(intent)
        }
    } catch (e: Exception) { onError(e.message ?: "Ошибка") }
}

data class UiState(val snapshot: SpeedSnapshot = SpeedSnapshot(), val isRunning: Boolean = false,
    val updateInfo: UpdateInfo? = null, val isCheckingUpdate: Boolean = false, 
    val showNoUpdateDialog: Boolean = false, val isDownloading: Boolean = false, 
    val downloadProgress: Float = 0f, val downloadError: String? = null, 
    val serverColo: String = "AUTO", val ipAddress: String = "Получение...", 
    val connectionType: String = "Определение...", val isTv: Boolean = false,
    val selectedServer: String = "Mail.ru")

class SpeedTestViewModel(context: Context) : ViewModel() {
    private val engine = SpeedTestEngine(context.applicationContext)
    private val appContext = context.applicationContext
    private val _state = MutableStateFlow(UiState())
    val state: StateFlow<UiState> = _state.asStateFlow()
    
    init {
        val uiModeManager = appContext.getSystemService(Context.UI_MODE_SERVICE) as? android.app.UiModeManager
        val isTv = uiModeManager?.currentModeType == android.content.res.Configuration.UI_MODE_TYPE_TELEVISION
        _state.value = _state.value.copy(isTv = isTv)

        viewModelScope.launch { try { val colo = engine.detectServerColo(); _state.value = _state.value.copy(serverColo = colo) } catch (_: Exception) {} }
        
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
                val network = cm?.activeNetwork
                val caps = cm?.getNetworkCapabilities(network)
                val type = when {
                    caps?.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) == true -> "Wi-Fi"
                    caps?.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET) == true -> "Ethernet"
                    caps?.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) == true -> "Мобильная"
                    caps?.hasTransport(NetworkCapabilities.TRANSPORT_VPN) == true -> "VPN"
                    else -> "Неизвестно"
                }
                
                var ip = "Нет IP"
                val interfaces = NetworkInterface.getNetworkInterfaces()
                while (interfaces.hasMoreElements()) {
                    val iface = interfaces.nextElement()
                    if (iface.isUp && !iface.isLoopback) {
                        val addresses = iface.inetAddresses
                        while (addresses.hasMoreElements()) {
                            val addr = addresses.nextElement()
                            if (addr is Inet4Address && !addr.isLoopbackAddress) {
                                ip = addr.hostAddress ?: "Нет IP"
                            }
                        }
                    }
                }
                withContext(Dispatchers.Main) {
                    _state.value = _state.value.copy(connectionType = type, ipAddress = ip)
                }
            } catch (e: Exception) {
                withContext(Dispatchers.Main) {
                    _state.value = _state.value.copy(ipAddress = "Ошибка IP")
                }
            }
        }
    }
    
    fun setServer(serverName: String) {
        _state.value = _state.value.copy(selectedServer = serverName)
    }
    
    fun startTest() {
        if (_state.value.isRunning) return
        _state.value = _state.value.copy(isRunning = true, snapshot = SpeedSnapshot(activeServer = _state.value.selectedServer), showNoUpdateDialog = false)
        viewModelScope.launch {
            try {
                engine.runFullTest(serverColo = _state.value.serverColo, serverName = _state.value.selectedServer).collect { snap ->
                    _state.value = _state.value.copy(snapshot = snap)
                }
            } catch (e: Exception) { _state.value = _state.value.copy(snapshot = _state.value.snapshot.copy(phase = "error")) }
            finally { _state.value = _state.value.copy(isRunning = false) }
        }
    }
    
    fun dismissUpdate() { _state.value = _state.value.copy(updateInfo = null, isDownloading = false, downloadProgress = 0f, downloadError = null) }
    fun dismissNoUpdate() { _state.value = _state.value.copy(showNoUpdateDialog = false) }
    
    fun installUpdate() {
        val update = _state.value.updateInfo ?: return
        _state.value = _state.value.copy(isDownloading = true, downloadProgress = 0f, downloadError = null)
        viewModelScope.launch {
            downloadAndInstallApk(appContext, update.downloadUrl,
                onProgress = { p -> _state.value = _state.value.copy(downloadProgress = p) },
                onError = { err -> _state.value = _state.value.copy(isDownloading = false, downloadError = err) }
            )
        }
    }
    
    fun checkForUpdates() {
        if (_state.value.isCheckingUpdate) return
        _state.value = _state.value.copy(isCheckingUpdate = true, updateInfo = null, showNoUpdateDialog = false, downloadError = null, isDownloading = false)
        viewModelScope.launch { val update = checkForUpdate(); if (update != null) _state.value = _state.value.copy(updateInfo = update, isCheckingUpdate = false) else _state.value = _state.value.copy(showNoUpdateDialog = true, isCheckingUpdate = false) }
    }
}

@Composable
fun NeonSpeedometer(speedMbps: Double, activeThreads: Int, isTv: Boolean, modifier: Modifier = Modifier) {
    var stableMax by remember { mutableStateOf(500.0) }
    LaunchedEffect(speedMbps) { val required = max(500.0, speedMbps * 1.2); if (required > stableMax) stableMax = required else if (stableMax - required > 200) stableMax = max(500.0, required) }
    val targetFraction = (speedMbps / stableMax).coerceIn(0.0, 1.0).toFloat()
    val animatedFraction by animateFloatAsState(targetValue = targetFraction, animationSpec = tween(durationMillis = 100, easing = FastOutSlowInEasing), label = "speed")
    val color = when { animatedFraction < 0.3f -> Color(0xFF007AFF); animatedFraction < 0.7f -> Color(0xFF5856D6); else -> Color(0xFFFF2D55) }
    val size = if (isTv) 300.dp else 240.dp
    val textSize = if (isTv) 72.sp else 56.sp
    
    Box(modifier = modifier.size(size), contentAlignment = Alignment.Center) {
        Canvas(modifier = Modifier.fillMaxSize()) {
            val radius = this.size.minDimension / 2; val center = Offset(this.size.width / 2, this.size.height / 2)
            drawCircle(color = color.copy(alpha = 0.15f * animatedFraction), radius = radius * 0.75f, center = center)
            drawCircle(color = color.copy(alpha = 0.08f * animatedFraction), radius = radius * 0.95f, center = center)
            val strokeWidth = if (isTv) 20f else 16f; val arcRadius = (this.size.minDimension - strokeWidth) / 2
            drawArc(color = Color.White.copy(alpha = 0.1f), startAngle = 135f, sweepAngle = 270f, useCenter = false, topLeft = Offset(center.x - arcRadius, center.y - arcRadius), size = Size(arcRadius * 2, arcRadius * 2), style = Stroke(width = strokeWidth, cap = StrokeCap.Round))
            drawArc(brush = Brush.sweepGradient(colors = listOf(color, color.copy(alpha = 0.4f)), center = center), startAngle = 135f, sweepAngle = 270f * animatedFraction, useCenter = false, topLeft = Offset(center.x - arcRadius, center.y - arcRadius), size = Size(arcRadius * 2, arcRadius * 2), style = Stroke(width = strokeWidth, cap = StrokeCap.Round))
            for (i in 0..10) { val angle = Math.toRadians((135 + i * 27).toDouble()); val inner = arcRadius - (if (isTv) 30f else 25f); val outer = arcRadius - (if (isTv) 10f else 8f); drawLine(color = Color.White.copy(alpha = if (i <= animatedFraction * 10) 0.7f else 0.25f), start = Offset(center.x + cos(angle).toFloat() * inner, center.y + sin(angle).toFloat() * inner), end = Offset(center.x + cos(angle).toFloat() * outer, center.y + sin(angle).toFloat() * outer), strokeWidth = if (isTv) 3f else 2f, cap = StrokeCap.Round) }
        }
        Column(horizontalAlignment = Alignment.CenterHorizontally) {
            Text(text = String.format(Locale.US, "%.1f", speedMbps), fontSize = textSize, fontWeight = FontWeight.Bold, color = Color.White, style = androidx.compose.ui.text.TextStyle(shadow = androidx.compose.ui.graphics.Shadow(color = color.copy(alpha = 0.6f), blurRadius = if (isTv) 10f else 6f)))
            Text("Mbps", color = Color.White.copy(alpha = 0.6f), fontSize = if (isTv) 18.sp else 16.sp, fontWeight = FontWeight.Light)
            Spacer(Modifier.height(if (isTv) 6.dp else 4.dp))
            Row(horizontalArrangement = Arrangement.Center) { repeat(activeThreads) { Box(modifier = Modifier.size(if (isTv) 6.dp else 5.dp).padding(if (isTv) 1.dp else 1.dp).background(color, RoundedCornerShape(1.dp))) } }
            Text("$activeThreads потоков", color = Color.White.copy(alpha = 0.5f), fontSize = if (isTv) 12.sp else 10.sp)
        }
    }
}

@Composable
fun LiquidGlassCard(modifier: Modifier = Modifier, content: @Composable () -> Unit) {
    val bgBrush = remember { Brush.verticalGradient(colors = listOf(Color.White.copy(alpha = 0.15f), Color.White.copy(alpha = 0.02f), Color.Transparent)) }
    val borderBrush = remember { Brush.linearGradient(colors = listOf(Color.White.copy(alpha = 0.3f), Color.White.copy(alpha = 0.05f), Color.White.copy(alpha = 0.2f))) }
    Card(modifier = modifier.drawBehind { drawRect(brush = bgBrush, topLeft = Offset.Zero, size = Size(size.width, size.height)) }.border(width = 1.dp, brush = borderBrush, shape = RoundedCornerShape(20.dp)),
        shape = RoundedCornerShape(20.dp), colors = CardDefaults.cardColors(containerColor = Color.White.copy(alpha = 0.08f)), elevation = CardDefaults.cardElevation(defaultElevation = 0.dp)) { content() }
}

@Composable
fun ServerSelectionDialog(servers: List<TestServer>, selectedServer: String, onServerSelected: (String) -> Unit, onDismiss: () -> Unit) {
    Dialog(onDismissRequest = onDismiss, properties = DialogProperties(usePlatformDefaultWidth = false)) {
        Card(modifier = Modifier.width(400.dp).padding(16.dp), shape = RoundedCornerShape(24.dp), colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.95f))) {
            Column(modifier = Modifier.padding(24.dp)) {
                Text("Выбор сервера", color = Color.White, fontSize = 24.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(16.dp))
                servers.forEach { server ->
                    val isSelected = server.name == selectedServer
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(12.dp))
                            .background(if (isSelected) Color(0xFF007AFF).copy(alpha = 0.2f) else Color.Transparent)
                            .clickable { onServerSelected(server.name); onDismiss() }
                            .padding(16.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Text(server.name, color = if (isSelected) Color(0xFF007AFF) else Color.White, fontSize = 18.sp, fontWeight = if (isSelected) FontWeight.Bold else FontWeight.Normal)
                        Spacer(Modifier.weight(1f))
                        if (isSelected) {
                            Text("✔", color = Color(0xFF007AFF), fontSize = 18.sp)
                        }
                    }
                }
                Spacer(Modifier.height(16.dp))
                Button(onClick = onDismiss, modifier = Modifier.fillMaxWidth().height(48.dp), shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) {
                    Text("Закрыть", fontSize = 16.sp, color = Color.White)
                }
            }
        }
    }
}

@Composable
fun UpdateDialog(updateInfo: UpdateInfo, isDownloading: Boolean, downloadProgress: Float, downloadError: String?, onInstall: () -> Unit, onDismiss: () -> Unit) {
    Dialog(onDismissRequest = { if (!isDownloading) onDismiss() }, properties = DialogProperties(usePlatformDefaultWidth = false, dismissOnBackPress = !isDownloading)) {
        Card(modifier = Modifier.width(600.dp).padding(16.dp), shape = RoundedCornerShape(24.dp), colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.95f))) {
            Column(modifier = Modifier.padding(24.dp).verticalScroll(rememberScrollState())) {
                Text("Доступно обновление!", color = Color(0xFF007AFF), fontSize = 28.sp, fontWeight = FontWeight.Bold)
                Spacer(Modifier.height(8.dp)); Text("Версия: ${updateInfo.newVersion}", color = Color.White, fontSize = 18.sp)
                Spacer(Modifier.height(12.dp)); Text("Что нового:", color = Color.White.copy(alpha = 0.7f), fontSize = 16.sp, fontWeight = FontWeight.Bold); Spacer(Modifier.height(8.dp))
                Text(updateInfo.changelog, color = Color.White.copy(alpha = 0.9f), fontSize = 16.sp, lineHeight = 22.sp)
                if (isDownloading) { Spacer(Modifier.height(16.dp)); Text("Скачивание... ${String.format(Locale.US, "%.0f", downloadProgress * 100)}%", color = Color(0xFF007AFF), fontSize = 16.sp, fontWeight = FontWeight.Bold); Spacer(Modifier.height(4.dp)); LinearProgressIndicator(progress = { downloadProgress }, modifier = Modifier.fillMaxWidth().height(8.dp).clip(RoundedCornerShape(4.dp)), color = Color(0xFF007AFF), trackColor = Color.White.copy(alpha = 0.1f)) }
                if (downloadError != null) { Spacer(Modifier.height(12.dp)); Text("Ошибка: $downloadError", color = Color(0xFFFF9500), fontSize = 14.sp, fontWeight = FontWeight.Medium) }
                Spacer(Modifier.height(20.dp))
                Row(horizontalArrangement = Arrangement.End, modifier = Modifier.fillMaxWidth()) {
                    Button(onClick = onDismiss, enabled = !isDownloading, modifier = Modifier.size(width = 120.dp, height = 48.dp), shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) { Text("Позже", fontSize = 16.sp, color = Color.White) }
                    Spacer(Modifier.width(12.dp))
                    if (!isDownloading) { Button(onClick = onInstall, modifier = Modifier.size(width = 140.dp, height = 48.dp), shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF007AFF))) { Text("Обновить", fontSize = 16.sp, fontWeight = FontWeight.Bold, color = Color.White) } } else { CircularProgressIndicator(color = Color(0xFF007AFF), modifier = Modifier.size(48.dp), strokeWidth = 3.dp) }
                }
            }
        }
    }
}

@Composable
fun NoUpdateDialog(onDismiss: () -> Unit) {
    Dialog(onDismissRequest = onDismiss, properties = DialogProperties(usePlatformDefaultWidth = false)) {
        Card(modifier = Modifier.width(400.dp).padding(16.dp), shape = RoundedCornerShape(24.dp), colors = CardDefaults.cardColors(containerColor = Color(0xFF1C1C1E).copy(alpha = 0.9f))) {
            Column(modifier = Modifier.padding(32.dp), horizontalAlignment = Alignment.CenterHorizontally) {
                Text("Обновлений нет", color = Color(0xFF34C759), fontSize = 28.sp, fontWeight = FontWeight.Bold); Spacer(Modifier.height(12.dp))
                Text("У вас последняя версия", color = Color.White.copy(alpha = 0.7f), fontSize = 18.sp); Spacer(Modifier.height(24.dp))
                Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.5f), fontSize = 16.sp); Spacer(Modifier.height(20.dp))
                Button(onClick = onDismiss, modifier = Modifier.size(width = 120.dp, height = 48.dp), shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C))) { Text("ОК", fontSize = 16.sp, color = Color.White) }
            }
        }
    }
}

@Composable
fun HomeScreen(state: UiState, onStartClick: () -> Unit, onCheckUpdateClick: () -> Unit, onInstallUpdate: () -> Unit, onDismissUpdate: () -> Unit, onDismissNoUpdate: () -> Unit, onServerSelected: (String) -> Unit) {
    var showServerDialog by remember { mutableStateOf(false) }
    
    Box(modifier = Modifier.fillMaxSize().background(Brush.linearGradient(colors = listOf(Color(0xFF0A0A0F), Color(0xFF1A1A2E), Color(0xFF0F0F1A)), start = Offset(0f, 0f), end = Offset(1f, 1f)))) {
        Column(
            modifier = Modifier.fillMaxSize().verticalScroll(rememberScrollState()).padding(if (state.isTv) 30.dp else 16.dp),
            horizontalAlignment = Alignment.CenterHorizontally
        ) {
            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween, verticalAlignment = Alignment.CenterVertically) {
                Text("ТЕСТ СКОРОСТИ", fontSize = if (state.isTv) 32.sp else 24.sp, fontWeight = FontWeight.Bold, color = Color.White)
                Row(verticalAlignment = Alignment.CenterVertically) { 
                    Text("Сервер: ${state.snapshot.activeServer}", color = Color(0xFF007AFF), fontSize = if (state.isTv) 12.sp else 10.sp)
                    Spacer(Modifier.width(10.dp))
                    Text("v$CURRENT_VERSION", color = Color.White.copy(alpha = 0.4f), fontSize = if (state.isTv) 14.sp else 12.sp) 
                }
            }
            
            Spacer(Modifier.height(if (state.isTv) 10.dp else 4.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(16.dp), verticalAlignment = Alignment.CenterVertically) {
                Text("Сеть: ${state.connectionType}", color = Color(0xFF34C759), fontSize = if (state.isTv) 14.sp else 12.sp, fontWeight = FontWeight.Medium)
                Text("IP: ${state.ipAddress}", color = Color.White.copy(alpha = 0.6f), fontSize = if (state.isTv) 14.sp else 12.sp)
            }
            Spacer(Modifier.height(if (state.isTv) 15.dp else 10.dp))

            Crossfade(targetState = state.snapshot.phase, label = "content_anim") { phase ->
                if (phase == "done") {
                    Column(horizontalAlignment = Alignment.CenterHorizontally) {
                        Row(horizontalArrangement = Arrangement.spacedBy(12.dp)) {
                            LiquidGlassCard(modifier = Modifier.size(width = if (state.isTv) 200.dp else 150.dp, height = if (state.isTv) 90.dp else 80.dp)) { Column(modifier = Modifier.fillMaxSize().padding(12.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) { Text("ЗАГРУЗКА", color = Color.White.copy(alpha = 0.7f), fontSize = if (state.isTv) 14.sp else 10.sp, fontWeight = FontWeight.Medium); Spacer(Modifier.height(4.dp)); Text("${String.format(Locale.US, "%.1f", state.snapshot.downloadMbps)} Mbps", color = Color(0xFF007AFF), fontSize = if (state.isTv) 24.sp else 20.sp, fontWeight = FontWeight.Bold) } }
                            LiquidGlassCard(modifier = Modifier.size(width = if (state.isTv) 200.dp else 150.dp, height = if (state.isTv) 90.dp else 80.dp)) { Column(modifier = Modifier.fillMaxSize().padding(12.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) { Text("ОТДАЧА", color = Color.White.copy(alpha = 0.7f), fontSize = if (state.isTv) 14.sp else 10.sp, fontWeight = FontWeight.Medium); Spacer(Modifier.height(4.dp)); Text("${String.format(Locale.US, "%.1f", state.snapshot.uploadMbps)} Mbps", color = Color(0xFF34C759), fontSize = if (state.isTv) 24.sp else 20.sp, fontWeight = FontWeight.Bold) } }
                        }
                    }
                } else {
                    val statusText = when (phase) { 
                        "ping" -> "Пинг: ${String.format(Locale.US, "%.0f", state.snapshot.pingMs)} мс"
                        "ping_done" -> "Пинг: ${String.format(Locale.US, "%.0f", state.snapshot.pingMs)} мс | Потери: ${String.format(Locale.US, "%.1f", state.snapshot.packetLoss)}%"
                        "download" -> "Загрузка: ${String.format(Locale.US, "%.1f", state.snapshot.currentSpeed)} Mbps"
                        "download_done" -> "Подготовка к отдаче..."
                        "upload" -> "Отдача: ${String.format(Locale.US, "%.1f", state.snapshot.currentSpeed)} Mbps"
                        "error" -> "Ошибка теста. Попробуйте снова."
                        else -> "Нажмите СТАРТ"
                    }
                    Text(statusText, color = Color.White.copy(alpha = 0.85f), fontSize = if (state.isTv) 20.sp else 16.sp, fontWeight = FontWeight.Medium)
                }
            }
            
            Spacer(Modifier.height(if (state.isTv) 15.dp else 10.dp))
            NeonSpeedometer(speedMbps = state.snapshot.currentSpeed, activeThreads = state.snapshot.activeThreads, isTv = state.isTv)
            Spacer(Modifier.height(if (state.isTv) 20.dp else 15.dp))

            if (state.isTv) {
                Row(horizontalArrangement = Arrangement.spacedBy(16.dp)) {
                    Button(onClick = onStartClick, enabled = !state.isRunning, modifier = Modifier.size(width = 160.dp, height = 56.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = if (state.isRunning) Color(0xFF3A3A3C) else Color(0xFF007AFF), contentColor = Color.White, disabledContainerColor = Color(0xFF3A3A3C))) { Text(if (state.isRunning) "ТЕСТ..." else "СТАРТ", fontSize = 18.sp, fontWeight = FontWeight.Bold) }
                    Button(onClick = { showServerDialog = true }, enabled = !state.isRunning, modifier = Modifier.size(width = 180.dp, height = 56.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF5856D6), contentColor = Color.White, disabledContainerColor = Color(0xFF2C2C2E))) { Text("СЕРВЕР", fontSize = 16.sp, fontWeight = FontWeight.Bold) }
                    Button(onClick = onCheckUpdateClick, enabled = !state.isCheckingUpdate, modifier = Modifier.size(width = 160.dp, height = 56.dp), shape = RoundedCornerShape(16.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C), contentColor = Color.White, disabledContainerColor = Color(0xFF2C2C2E))) { Text(if (state.isCheckingUpdate) "..." else "ОБНОВИТЬ", fontSize = 16.sp, fontWeight = FontWeight.Bold) }
                }
            } else {
                Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
                    Button(onClick = onStartClick, enabled = !state.isRunning, modifier = Modifier.weight(1f).height(50.dp), shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = if (state.isRunning) Color(0xFF3A3A3C) else Color(0xFF007AFF), contentColor = Color.White, disabledContainerColor = Color(0xFF3A3A3C))) { Text(if (state.isRunning) "..." else "СТАРТ", fontSize = 12.sp, fontWeight = FontWeight.Bold) }
                    Button(onClick = { showServerDialog = true }, enabled = !state.isRunning, modifier = Modifier.weight(1f).height(50.dp), shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF5856D6), contentColor = Color.White, disabledContainerColor = Color(0xFF2C2C2E))) { Text("СЕРВЕР", fontSize = 10.sp, fontWeight = FontWeight.Bold) }
                    Button(onClick = onCheckUpdateClick, enabled = !state.isCheckingUpdate, modifier = Modifier.weight(1f).height(50.dp), shape = RoundedCornerShape(12.dp), colors = ButtonDefaults.buttonColors(containerColor = Color(0xFF3A3A3C), contentColor = Color.White, disabledContainerColor = Color(0xFF2C2C2E))) { Text(if (state.isCheckingUpdate) "..." else "ОБНОВИТЬ", fontSize = 10.sp, fontWeight = FontWeight.Bold) }
                }
            }
            Spacer(Modifier.height(20.dp))
        }
        if (state.updateInfo != null) UpdateDialog(updateInfo = state.updateInfo!!, isDownloading = state.isDownloading, downloadProgress = state.downloadProgress, downloadError = state.downloadError, onInstall = onInstallUpdate, onDismiss = onDismissUpdate)
        if (state.showNoUpdateDialog) NoUpdateDialog(onDismiss = onDismissNoUpdate)
        if (showServerDialog) {
            ServerSelectionDialog(
                servers = SpeedTestEngine(LocalContext.current).servers,
                selectedServer = state.selectedServer,
                onServerSelected = onServerSelected,
                onDismiss = { showServerDialog = false }
            )
        }
    }
}

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContent {
            val context = LocalContext.current
            val viewModel: SpeedTestViewModel = viewModel(factory = object : androidx.lifecycle.ViewModelProvider.Factory {
                @Suppress("UNCHECKED_CAST")
                override fun <T : androidx.lifecycle.ViewModel> create(modelClass: Class<T>): T = SpeedTestViewModel(context) as T
            })
            val state by viewModel.state.collectAsState()
            MaterialTheme(colorScheme = darkColorScheme(primary = Color(0xFF007AFF), background = Color(0xFF0A0A0F), surface = Color(0xFF1C1C1E), onBackground = Color.White, onSurface = Color.White)) {
                HomeScreen(
                    state = state,
                    onStartClick = viewModel::startTest,
                    onCheckUpdateClick = { viewModel.checkForUpdates() },
                    onInstallUpdate = viewModel::installUpdate,
                    onDismissUpdate = viewModel::dismissUpdate,
                    onDismissNoUpdate = viewModel::dismissNoUpdate,
                    onServerSelected = viewModel::setServer
                )
            }
        }
    }
}