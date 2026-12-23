package eu.emufii.app.artwork

import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.os.PowerManager
import androidx.core.app.NotificationCompat
import eu.emufii.app.R
import eu.emufii.app.notify.AppForeground
import eu.emufii.app.notify.Notifications
import eu.emufii.app.settings.Atmosphere
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

/** One owner at a time. A manual scan supersedes automatic preparation. */
internal class JingleSession(val job: Job, val progress: StateFlow<ScrapeProgress?>) {
    val paused = MutableStateFlow(false)
    @Volatile var cancelledByUser = false

    suspend fun checkpoint() {
        currentCoroutineContext().ensureActive()
        paused.first { !it }
    }
}

internal class JingleService : Service() {
    companion object {
        private const val CHANNEL = "jingle_preparation"
        private const val ID = 4127
        private val active = MutableStateFlow<JingleSession?>(null)
        // Keep a cancelled pass from restarting on unlock or a library refresh.
        private val cancelled = MutableStateFlow(false)

        fun allowNextPass() {
            cancelled.value = false
        }

        fun available(context: Context): Boolean {
            val manager = context.getSystemService(NotificationManager::class.java)
            return Notifications.allowed(context) &&
                manager.getNotificationChannel(CHANNEL)?.importance != NotificationManager.IMPORTANCE_NONE
        }

        val automaticAllowed = combine(AppForeground.launcherShown, active, cancelled) { shown, session, stopped ->
            !stopped && (shown || session?.progress === LibraryJingles.progress)
        }

        suspend fun begin(context: Context, progress: StateFlow<ScrapeProgress?>): JingleSession? {
            val session = JingleSession(currentCoroutineContext().job, progress)
            return withContext(Dispatchers.Main.immediate) {
                if (!Atmosphere.get(context).backgroundJingles.value || !AppForeground.launcherShown.value ||
                    !available(context) || (progress === LibraryJingles.progress && LibraryScrape.running)
                ) return@withContext null
                active.value = session
                session.job.invokeOnCompletion { active.compareAndSet(session, null) }
                try {
                    // Start only from a visible launcher. A short pass can finish before onStartCommand.
                    context.startService(Intent(context, JingleService::class.java))
                    session
                } catch (error: RuntimeException) {
                    android.util.Log.w("JingleService", "Background preparation unavailable", error)
                    active.compareAndSet(session, null)
                    null
                }
            }
        }
    }

    private val scope = CoroutineScope(Dispatchers.Main.immediate + Job())
    private val wake by lazy {
        getSystemService(PowerManager::class.java).newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "Emufii:Jingles")
    }
    private var observer: Job? = null

    override fun onBind(intent: Intent?) = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val session = active.value
        if (session == null) {
            stopSelf()
            return START_NOT_STICKY
        }
        if (intent?.action != null) {
            if (intent.getIntExtra("session", 0) == session.hashCode()) {
                when (intent.action) {
                    "pause" -> session.paused.value = true
                    "resume" -> session.paused.value = false
                    "cancel" -> cancelPass(session)
                }
            }
            return START_NOT_STICKY
        }
        getSystemService(NotificationManager::class.java).createNotificationChannel(
            NotificationChannel(CHANNEL, getString(R.string.jingle_preparation), NotificationManager.IMPORTANCE_LOW)
        )
        observer?.cancel()
        observer = scope.launch {
            combine(active, session.progress, session.paused, Atmosphere.get(this@JingleService).backgroundJingles) {
                owner, progress, paused, enabled ->
                if (owner !== session || !enabled || progress?.finished == true) {
                    if (owner === session) {
                        session.paused.value = false
                        active.compareAndSet(session, null)
                    }
                    if (active.value == null) finishService()
                    false
                } else {
                    try {
                        display(session, progress, paused)
                        true
                    } catch (error: IllegalStateException) {
                        // Android may withdraw foreground eligibility between enqueue and promotion.
                        android.util.Log.w("JingleService", "Foreground promotion refused", error)
                        session.paused.value = false
                        active.compareAndSet(session, null)
                        finishService()
                        false
                    }
                }
            }.first { !it }
        }
        return START_NOT_STICKY
    }

    private fun display(session: JingleSession, progress: ScrapeProgress?, paused: Boolean) {
        fun action(name: String) = PendingIntent.getService(
            this, session.hashCode(), Intent(this, JingleService::class.java)
                .setAction(name).putExtra("session", session.hashCode()), PendingIntent.FLAG_IMMUTABLE
        )
        val total = progress?.total ?: 0
        val done = progress?.done ?: 0
        val notification = NotificationCompat.Builder(this, CHANNEL)
            .setSmallIcon(android.R.drawable.ic_media_play)
            .setContentTitle(getString(if (paused) R.string.jingle_paused else R.string.jingle_preparation))
            .setContentText(if (total > 0) getString(R.string.jingle_progress_count, done, total) else getString(R.string.scrape_preparing))
            .setProgress(total, done, total == 0)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setForegroundServiceBehavior(NotificationCompat.FOREGROUND_SERVICE_IMMEDIATE)
            .addAction(0, getString(if (paused) R.string.jingle_resume_action else R.string.jingle_pause_action),
                action(if (paused) "resume" else "pause"))
            .addAction(0, getString(R.string.jingle_cancel_action), action("cancel"))
            .build()
        startForeground(ID, notification)
        if (paused) releaseWake() else if (!wake.isHeld) wake.acquire(6 * 60 * 60 * 1000L)
    }

    private fun cancelPass(session: JingleSession) {
        session.cancelledByUser = true
        cancelled.value = true
        active.compareAndSet(session, null)
        session.job.cancel()
        finishService()
    }

    override fun onTimeout(startId: Int, fgsType: Int) {
        active.value?.let { cancelPass(it) } ?: finishService()
    }

    private fun releaseWake() {
        if (wake.isHeld) wake.release()
    }

    private fun finishService() {
        releaseWake()
        stopForeground(STOP_FOREGROUND_REMOVE)
        stopSelf()
    }

    override fun onDestroy() {
        scope.cancel()
        releaseWake()
        super.onDestroy()
    }
}
