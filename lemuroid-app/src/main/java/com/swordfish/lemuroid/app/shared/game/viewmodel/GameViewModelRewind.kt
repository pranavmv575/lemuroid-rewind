package com.swordfish.lemuroid.app.shared.game.viewmodel

import androidx.lifecycle.DefaultLifecycleObserver
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleOwner
import com.swordfish.lemuroid.app.mobile.feature.settings.SettingsManager
import com.swordfish.lemuroid.common.coroutines.launchOnState
import com.swordfish.lemuroid.lib.library.CoreID
import com.swordfish.lemuroid.lib.library.SystemCoreConfig
import com.swordfish.libretrodroid.GLRetroView
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import timber.log.Timber

class GameViewModelRewind(
    private val systemCoreConfig: SystemCoreConfig,
    private val retroGameView: GameViewModelRetroGameView,
    private val settingsManager: SettingsManager,
    private val isLoadingState: () -> Boolean,
    private val scope: CoroutineScope,
) : DefaultLifecycleObserver {
    private data class RewindConfig(
        val captureIntervalMs: Long,
        val maxSnapshots: Int,
        val maxBufferBytes: Long,
    )

    val isSupported: Boolean = systemCoreConfig.statesSupported

    private val defaultConfig: RewindConfig = configForCore(systemCoreConfig.coreID)
    private val bufferMutex = Mutex()
    private val snapshots = ArrayDeque<ByteArray>()
    private var totalBytes: Long = 0L

    private val _isEnabled = MutableStateFlow(true)
    val isEnabled: StateFlow<Boolean> = _isEnabled.asStateFlow()

    private val _isRewinding = MutableStateFlow(false)
    val isRewinding: StateFlow<Boolean> = _isRewinding.asStateFlow()

    private val _canRewind = MutableStateFlow(false)
    val canRewind: StateFlow<Boolean> = _canRewind.asStateFlow()

    private var rewindJob: Job? = null

    override fun onCreate(owner: LifecycleOwner) {
        super.onCreate(owner)
        if (!isSupported) return

        owner.launchOnState(Lifecycle.State.RESUMED) {
            runCaptureLoop()
        }
    }

    override fun onPause(owner: LifecycleOwner) {
        super.onPause(owner)
        stopRewind()
    }

    override fun onDestroy(owner: LifecycleOwner) {
        super.onDestroy(owner)
        stopRewind()
        scope.launch {
            clear()
        }
    }

    private suspend fun readEffectiveConfig(): RewindConfig {
        val enabled = settingsManager.enableRewind()
        _isEnabled.value = enabled
        val userMaxSnapshots = settingsManager.rewindBufferSize().coerceIn(5, 120)
        val userIntervalMs = settingsManager.rewindIntervalMs().toLongOrNull()?.coerceIn(250L, 5000L)
            ?: defaultConfig.captureIntervalMs
        val isHeavy = systemCoreConfig.coreID in HEAVY_CORES
        return RewindConfig(
            captureIntervalMs = if (isHeavy) maxOf(userIntervalMs, 1000L) else userIntervalMs,
            maxSnapshots = if (isHeavy) minOf(userMaxSnapshots, 20) else userMaxSnapshots,
            maxBufferBytes = defaultConfig.maxBufferBytes,
        )
    }

    private suspend fun runCaptureLoop() {
        readEffectiveConfig()
        try {
            retroGameView.waitGLEvent<GLRetroView.GLRetroEvents.FrameRendered>()
        } catch (e: Throwable) {
            Timber.w(e, "Rewind failed waiting for first frame")
            return
        }

        while (true) {
            val config = readEffectiveConfig()
            delay(config.captureIntervalMs)
            if (!_isEnabled.value || _isRewinding.value || isLoadingState()) continue

            val view = retroGameView.retroGameView ?: continue
            val stateBytes =
                try {
                    withContext(Dispatchers.IO) {
                        view.serializeState(true)
                    }
                } catch (e: Throwable) {
                    Timber.w(e, "Rewind snapshot capture failed for %s", systemCoreConfig.coreID)
                    continue
                }

            if (stateBytes.isEmpty() || stateBytes.size.toLong() > config.maxBufferBytes / 2L) {
                continue
            }

            bufferMutex.withLock {
                snapshots.addLast(stateBytes)
                totalBytes += stateBytes.size.toLong()
                while (
                    snapshots.size > config.maxSnapshots ||
                    (totalBytes > config.maxBufferBytes && snapshots.size > 1)
                ) {
                    val evicted = snapshots.removeFirst()
                    totalBytes -= evicted.size.toLong()
                }
                _canRewind.value = snapshots.isNotEmpty()
            }
        }
    }

    fun startRewind() {
        if (!isSupported || !_isEnabled.value || _isRewinding.value || isLoadingState()) return

        _isRewinding.value = true
        rewindJob =
            scope.launch {
                try {
                    while (isActive && _isRewinding.value) {
                        val snapshot =
                            bufferMutex.withLock {
                                val popped = if (snapshots.isNotEmpty()) snapshots.removeLast() else null
                                if (popped != null) {
                                    totalBytes -= popped.size.toLong()
                                }
                                _canRewind.value = snapshots.isNotEmpty()
                                popped
                            } ?: break

                        val view = retroGameView.retroGameView ?: break
                        val restored =
                            try {
                                withContext(Dispatchers.IO) {
                                    view.unserializeState(snapshot)
                                }
                            } catch (e: Throwable) {
                                Timber.w(e, "Rewind snapshot restore failed for %s", systemCoreConfig.coreID)
                                false
                            }

                        if (!restored) {
                            Timber.d("Rewind unserializeState returned false; skipping snapshot")
                        }

                        delay(REWIND_STEP_DELAY_MS)
                    }
                } finally {
                    _isRewinding.value = false
                }
            }
    }

    fun stopRewind() {
        _isRewinding.value = false
        rewindJob?.cancel()
        rewindJob = null
    }

    suspend fun clear() {
        stopRewind()
        bufferMutex.withLock {
            snapshots.clear()
            totalBytes = 0L
            _canRewind.value = false
        }
    }

    companion object {
        private const val REWIND_STEP_DELAY_MS = 180L

        private val HEAVY_CORES =
            setOf(
                CoreID.PPSSPP,
                CoreID.MUPEN64_PLUS_NEXT,
                CoreID.MELONDS,
                CoreID.DESMUME,
                CoreID.PCSX_REARMED,
            )

        private fun configForCore(coreID: CoreID): RewindConfig {
            return if (coreID in HEAVY_CORES) {
                RewindConfig(
                    captureIntervalMs = 1500L,
                    maxSnapshots = 10,
                    maxBufferBytes = 64L * 1024L * 1024L,
                )
            } else {
                RewindConfig(
                    captureIntervalMs = 500L,
                    maxSnapshots = 30,
                    maxBufferBytes = 24L * 1024L * 1024L,
                )
            }
        }
    }
}
