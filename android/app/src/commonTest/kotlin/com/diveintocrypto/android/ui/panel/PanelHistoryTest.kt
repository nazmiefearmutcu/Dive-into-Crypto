package com.diveintocrypto.android.ui.panel

import com.diveintocrypto.android.data.binance.FundingRatePoint
import com.diveintocrypto.android.data.binance.LongShortRatioPoint
import com.diveintocrypto.android.data.binance.OpenInterestPoint
import com.diveintocrypto.android.data.binance.TakerLongShortRatioPoint
import com.diveintocrypto.android.data.binance.UpstreamHttpException
import com.diveintocrypto.android.domain.model.Candle
import io.ktor.client.network.sockets.ConnectTimeoutException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

class PanelHistoryTest {
    private val bars = List(60) { i ->
        Candle(openTime = i * 60_000L, open = 100.0, high = 102.0, low = 98.0,
            close = 101.0, volume = 1.0, closeTime = (i + 1) * 60_000L - 1)
    }
    private val rates = listOf(FundingRatePoint(0L, 0.0001))
    private val ratios = listOf(LongShortRatioPoint(0L, 0.5, 0.5, 1.0))

    private suspend fun load(
        candles: suspend () -> List<Candle> = { bars },
        funding: suspend () -> List<FundingRatePoint> = { rates },
        accounts: suspend () -> List<LongShortRatioPoint> = { ratios },
        onCandles: suspend (List<Candle>) -> Unit = {},
    ) = loadPanelHistory(
        candles, { listOf(OpenInterestPoint(0L, 1.0, 100.0)) }, accounts,
        { ratios }, { listOf(TakerLongShortRatioPoint(0L, 1.0, 1.0, 1.0)) },
        { ratios }, funding, onCandles,
    )

    @Test
    fun fundingTimeoutDoesNotCancelSlowerCandlesOrLeaveAnOldVerdict() = runTest {
        var reads = 0
        var state = PanelUiState(hasVerdict = true)
        val result = load(
            candles = { delay(1_500); bars },
            funding = { reads++; throw ConnectTimeoutException("fundingRate timed out") },
            onCandles = { state = state.withPriceHistory(PanelViewModel.computeChartSeries(it), 42L) },
        )
        assertIs<ConnectTimeoutException>(result.exceptionOrNull())
        assertEquals(2, reads)
        assertEquals(bars, state.chartCandles)
        assertEquals(101.0, state.currentPrice)
        assertEquals(60, state.ema20.size)
        assertFalse(state.isLoading)
        assertFalse(state.hasVerdict)
    }

    @Test
    fun candlesAppearBeforePendingFundingAndOnlyTheTimedOutRequestRetries() = runTest {
        val chart = CompletableDeferred<List<Candle>>()
        val release = CompletableDeferred<Unit>()
        var candleReads = 0
        var fundingReads = 0
        val task = async {
            load(
                candles = { candleReads++; bars },
                funding = {
                    release.await()
                    if (++fundingReads == 1) throw ConnectTimeoutException("fundingRate")
                    rates
                },
                onCandles = { chart.complete(it) },
            )
        }
        assertEquals(bars, chart.await())
        assertFalse(task.isCompleted)
        release.complete(Unit)
        val series = task.await().getOrThrow()
        assertTrue(series.complete)
        assertEquals(rates, series.funding)
        assertEquals(1, candleReads)
        assertEquals(2, fundingReads)
    }

    @Test
    fun missingSeriesNeverBecomesAFullVerdict() = runTest {
        assertFalse(load(funding = { emptyList() }).getOrThrow().complete)
        assertFalse(load(accounts = { emptyList() }).getOrThrow().complete)
        assertTrue(load().getOrThrow().complete)
    }

    @Test
    fun refusalsAndRateLimitsAreNotRetried() = runTest {
        for (status in listOf(403, 418, 429, 451)) {
            var reads = 0
            val result = load(accounts = { reads++; throw UpstreamHttpException("ratio", status) })
            assertEquals(status, assertIs<UpstreamHttpException>(result.exceptionOrNull()).status)
            assertEquals(1, reads)
        }
    }

    @Test
    fun failedCandlesNeverPublishSyntheticHistory() = runTest {
        var reads = 0
        assertFailsWith<ConnectTimeoutException> {
            load(
                candles = { reads++; throw ConnectTimeoutException("klines") },
                onCandles = { error("No price data should be published") },
            )
        }
        assertEquals(2, reads)
    }

    @Test
    fun cancellingTheLoadStopsChildrenAndSuppressesLateUpdates() = runTest {
        val started = CompletableDeferred<Unit>()
        var cancelled = false
        var published = false
        val job = async {
            load(
                candles = { awaitCancellation() },
                funding = {
                    started.complete(Unit)
                    try { awaitCancellation() } finally { cancelled = true }
                },
                onCandles = { published = true },
            )
        }
        started.await()
        job.cancelAndJoin()
        assertTrue(cancelled)
        assertFalse(published)
        assertFailsWith<CancellationException> { load(funding = { throw CancellationException() }) }
    }
}
