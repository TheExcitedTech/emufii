package eu.emufii.app.artwork

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class JingleSessionTest {
    @Test fun pauseGatesAllWorkersUntilResume() = runBlocking {
        val session = JingleSession(Job(), MutableStateFlow(null))
        session.paused.value = true
        var completed = 0
        val workers = List(3) {
            launch(session.job, start = CoroutineStart.UNDISPATCHED) {
                session.checkpoint()
                completed++
            }
        }
        assertEquals(0, completed)
        session.paused.value = false
        workers.forEach { it.join() }
        assertEquals(3, completed)
    }

    @Test fun cancelWhilePausedDoesNotStartAnotherGame() = runBlocking {
        val session = JingleSession(Job(), MutableStateFlow(null))
        session.paused.value = true
        val worker = launch(session.job, start = CoroutineStart.UNDISPATCHED) {
            session.checkpoint()
            error("Cancelled worker started a game")
        }
        session.job.cancel()
        worker.join()
        assertTrue(worker.isCancelled)
    }
}
