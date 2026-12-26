package com.diveintocrypto.android.ui.panel

import com.diveintocrypto.android.data.binance.FundingRatePoint
import com.diveintocrypto.android.data.binance.LongShortRatioPoint
import com.diveintocrypto.android.data.binance.OpenInterestPoint
import com.diveintocrypto.android.data.binance.TakerLongShortRatioPoint
import com.diveintocrypto.android.data.binance.UpstreamHttpException
import com.diveintocrypto.android.domain.model.Candle
import io.ktor.client.network.sockets.ConnectTimeoutException
import io.ktor.client.network.sockets.SocketTimeoutException
import io.ktor.client.plugins.HttpRequestTimeoutException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive

internal data class PanelSeries(
    val oi: List<OpenInterestPoint>,
    val accounts: List<LongShortRatioPoint>,
    val positions: List<LongShortRatioPoint>,
    val taker: List<TakerLongShortRatioPoint>,
    val global: List<LongShortRatioPoint>,
    val funding: List<FundingRatePoint>,
) {
    val complete: Boolean get() = oi.isNotEmpty() && accounts.isNotEmpty() &&
        positions.isNotEmpty() && taker.isNotEmpty() && global.isNotEmpty() && funding.isNotEmpty()
}

// Retry only the affected read, once. Never retry a refusal, rate limit or cancellation.
private suspend fun <T> panelRead(read: suspend () -> T): T {
    try {
        return read()
    } catch (e: Exception) {
        if (e is CancellationException) throw e
        if (e !is ConnectTimeoutException && e !is SocketTimeoutException &&
            e !is HttpRequestTimeoutException && !(e is UpstreamHttpException && e.status in 500..599)
        ) throw e
    }
    delay(750)
    return read()
}

// Catch inside the child job. Catching only at await() would still cancel the candle request.
private fun <T> CoroutineScope.seriesRead(read: suspend () -> T) = async {
    try {
        Result.success(panelRead(read))
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        Result.failure(e)
    }
}

/** Publish the chart as soon as it is available. Only the verdict needs all six other feeds. */
internal suspend fun loadPanelHistory(
    candles: suspend () -> List<Candle>,
    oi: suspend () -> List<OpenInterestPoint>,
    accounts: suspend () -> List<LongShortRatioPoint>,
    positions: suspend () -> List<LongShortRatioPoint>,
    taker: suspend () -> List<TakerLongShortRatioPoint>,
    global: suspend () -> List<LongShortRatioPoint>,
    funding: suspend () -> List<FundingRatePoint>,
    onCandles: suspend (List<Candle>) -> Unit,
): Result<PanelSeries> = coroutineScope {
    val interest = seriesRead(oi)
    val accountRatio = seriesRead(accounts)
    val positionRatio = seriesRead(positions)
    val takerRatio = seriesRead(taker)
    val globalRatio = seriesRead(global)
    val fundingRate = seriesRead(funding)
    val history = panelRead(candles)
    ensureActive()
    onCandles(history)
    Result.success(PanelSeries(
        oi = interest.await().getOrElse { return@coroutineScope Result.failure(it) },
        accounts = accountRatio.await().getOrElse { return@coroutineScope Result.failure(it) },
        positions = positionRatio.await().getOrElse { return@coroutineScope Result.failure(it) },
        taker = takerRatio.await().getOrElse { return@coroutineScope Result.failure(it) },
        global = globalRatio.await().getOrElse { return@coroutineScope Result.failure(it) },
        funding = fundingRate.await().getOrElse { return@coroutineScope Result.failure(it) },
    ))
}

internal fun PanelUiState.withPriceHistory(chart: PanelViewModel.ChartSeries, now: Long): PanelUiState =
    copy(
        chartCandles = chart.candles,
        ema20 = chart.ema20,
        ema50 = chart.ema50,
        bbUpper = chart.bbUpper,
        bbLower = chart.bbLower,
        currentPrice = chart.candles.lastOrNull()?.close ?: currentPrice,
        lastUpdateMs = if (chart.candles.isEmpty()) lastUpdateMs else now,
        isLoading = false,
        hasVerdict = false,
        planning = null,
    )
