import assert from "node:assert/strict";
import test from "node:test";
import {
  buildPhase6Portfolio,
  deriveSelectionTargetWithinLimit,
  mergeProviderUniverseTokens,
} from "./phase1-execution.service";

type Universe = Parameters<typeof mergeProviderUniverseTokens>[0];
type UniverseToken = Parameters<typeof mergeProviderUniverseTokens>[1][number];
type Candidate = Parameters<typeof buildPhase6Portfolio>[0][number];

function row(coingeckoId: string, symbol: string, name: string, marketCapRank: number, change7d = 1): UniverseToken {
  return {
    coingeckoId,
    symbol,
    name,
    marketCapRank,
    volume24hUsd: 1000,
    volume7dEstimatedUsd: 7000,
    volume30dEstimatedUsd: 30000,
    priceChangePct7d: change7d,
    priceChangePct30d: null,
    sourceTags: new Set(["top_volume_7_30d_proxy"]),
    profileMatchReasons: new Set(),
  } as UniverseToken;
}

test("the same coin from two providers becomes one entry", () => {
  const universe: Universe = new Map();
  mergeProviderUniverseTokens(universe, [
    row("coinlore-90", "BTC", "Bitcoin", 1),
    row("coinlore-2710", "BNB", "Binance Coin", 5),
  ]);
  const matched = mergeProviderUniverseTokens(universe, [
    row("bitcoin", "BTC", "Bitcoin", 1),
    row("binance-coin", "BNB", "BNB", 5),
  ]);
  assert.equal(matched, 2);
  assert.deepEqual([...universe.keys()].sort(), ["binance-coin", "bitcoin"]);
  assert.equal(universe.get("bitcoin")?.volume24hUsd, 1000);
});

test("different coins that share a ticker stay separate", () => {
  const universe: Universe = new Map();
  mergeProviderUniverseTokens(universe, [
    row("coinlore-134", "ZEC", "Zcash", 12),
    row("coinlore-7", "ABC", "Alpha", 100, 2),
  ]);
  mergeProviderUniverseTokens(universe, [
    row("zcash-token", "ZEC", "Zcash Token", 226),
    row("zcash", "ZEC", "Zcash", 11),
    row("abacus", "ABC", "Abacus", 120, -30),
  ]);
  assert.deepEqual([...universe.keys()].sort(), ["abacus", "coinlore-7", "zcash", "zcash-token"]);
});

function candidate(symbol: string, bucket: Candidate["bucket"], compositeScore: number): Candidate {
  return {
    token: {
      coingecko_id: symbol.toLowerCase(),
      symbol,
      name: symbol,
      market_cap_rank: 10,
      token_category: bucket === "stablecoin" ? "stablecoin" : "core",
      rank_bucket: "top_100",
      exchange_depth_proxy: "high",
      stablecoin_validation_state: bucket === "stablecoin" ? "trusted_stablecoin" : "not_stablecoin",
      profile_match_reasons: [],
      liquidity_score: 0.9,
      structural_score: 0.9,
      screening_score: 0.9,
    } as unknown as Candidate["token"],
    qualityScore: 0.8,
    riskScore: 0.2,
    compositeScore,
    profileBoost: 0,
    bucket,
  };
}

function build(candidates: Candidate[], cap: number, highVolatilityCap = 0.02) {
  return buildPhase6Portfolio(
    candidates,
    {
      risk_budget: 0.08,
      stablecoin_minimum: 0.648,
      max_single_asset_exposure: cap,
      high_volatility_asset_cap: highVolatilityCap,
    },
    "Conservative",
    "capital_preservation",
    "Bluechips",
    "1-3_years",
  ).allocations;
}

const total = (rows: { allocation_weight: number }[]) => rows.reduce((sum, entry) => sum + entry.allocation_weight, 0);
const coins = ["BTC", "ETH", "SOL", "XRP", "ZEC", "BNB", "TRX"];

test("enough coins are selected to respect the single-asset limit", () => {
  const limits = { stablecoin_minimum: 0.648, max_single_asset_exposure: 0.061 };
  assert.equal(deriveSelectionTargetWithinLimit(6, "Conservative", limits, 1), 7);
  assert.equal(
    deriveSelectionTargetWithinLimit(12, "Aggressive", { stablecoin_minimum: 0.3868, max_single_asset_exposure: 0.2766 }, 1),
    12,
  );
});

test("no coin goes over the single-asset limit", () => {
  const rows = build(
    [candidate("USDT", "stablecoin", 0.82), ...coins.map((symbol, i) => candidate(symbol, i < 2 ? "core" : "satellite", 0.8 - i * 0.03))],
    0.061,
  );
  assert.ok(Math.abs(total(rows) - 1) < 1e-6);
  for (const entry of rows) if (entry.symbol !== "USDT") assert.ok(entry.allocation_weight <= 0.061 + 1e-6, entry.symbol);
  assert.ok(Math.abs(rows.find((entry) => entry.symbol === "USDT")!.allocation_weight - 0.648) < 1e-5);
});

test("with too few coins the rest stays in stablecoins", () => {
  const rows = build([candidate("USDT", "stablecoin", 0.82), candidate("BTC", "core", 0.8), candidate("ETH", "core", 0.8)], 0.061);
  assert.ok(Math.abs(total(rows) - 1) < 1e-6);
  assert.ok(Math.abs(rows.find((entry) => entry.symbol === "USDT")!.allocation_weight - 0.878) < 1e-5);
});

test("weight released by the high-volatility cap also respects the limit", () => {
  const rows = build(
    [candidate("USDT", "stablecoin", 0.82), candidate("BTC", "core", 0.8), candidate("DOGE", "high_volatility", 0.7), candidate("PEPE", "high_volatility", 0.7)],
    0.2,
  );
  assert.ok(Math.abs(total(rows) - 1) < 1e-6);
  assert.ok(rows.find((entry) => entry.symbol === "BTC")!.allocation_weight <= 0.2 + 1e-6);
  assert.ok(total(rows.filter((entry) => entry.bucket === "high_volatility")) <= 0.02 + 1e-6);
});
