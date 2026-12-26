import type { ReactNode } from "react";
import {
	TRADE_MOOD_THRESHOLD,
	TRADE_MOOD_WEIGHTS,
	shiftWilling,
	tradeMoodRaw,
	type TradeMoodInfo,
} from "../../common/tradeMood.ts";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { HelpPopover } from "./HelpPopover.tsx";

const [NOW, LAST, BEFORE_LAST] = TRADE_MOOD_WEIGHTS;

// Good players (1 point each) a team can trade away without a penalty: in one
// season with no trades in the two before it, and every season.
export const FREE_IN_ONE_SEASON = Math.floor(TRADE_MOOD_THRESHOLD / NOW);
export const FREE_EVERY_SEASON = Math.floor(
	TRADE_MOOD_THRESHOLD / (NOW + LAST + BEFORE_LAST),
);

const EXAMPLE_TOTALS = [1, 2, 4].map((over) => TRADE_MOOD_THRESHOLD + over);

// What tradedAwayCharge gives about 1 and about half a point. Only in
// basketball does a player's ovr mean the same at every position.
const GOOD_OVR = 60;
const BENCH_OVR = 48;
const Ovr = ({ children }: { children: ReactNode }) =>
	__SPORT === "basketball" ? (
		<div className="small fw-normal text-body-secondary">{children}</div>
	) : null;

// The trade penalty from the start, for somebody who has never heard of it.
// The numbers are worked out from the ones the game uses.
export const TradeMoodHelp = ({ info }: { info: TradeMoodInfo }) => {
	const { gender } = useLocal(["gender"]);
	const he = helpers.pronoun(gender, "he");

	return (
		<HelpPopover className="ms-2" maxWidth={380} title="Trade penalty">
			<div className="overflow-auto" style={{ maxHeight: "65vh" }}>
				<p>
					Players don't like a team that trades a lot of players away. If a team
					does it too much, every player's mood toward that team drops.{" "}
					{info.canRefuse
						? "Its players are less likely to re-sign, free agents are less likely to sign, and unhappy players ask for more money."
						: "Unhappy players ask for more money."}
				</p>

				<b>When does it start?</b>
				<p>
					Every player traded away adds points. Up to {TRADE_MOOD_THRESHOLD}{" "}
					points, nothing happens. Above {TRADE_MOOD_THRESHOLD}, the penalty
					starts, and it grows with every point.
				</p>

				<b>How many points is a player?</b>
				<p>
					It depends on how good {he} is and when {he} was traded. Old trades
					count less, then not at all.
				</p>
				<table className="table table-sm">
					<thead>
						<tr>
							<th>Traded</th>
							<th className="text-end">
								Good player
								<Ovr>{GOOD_OVR}+ ovr</Ovr>
							</th>
							<th className="text-end">
								Bench player
								<Ovr>about {BENCH_OVR} ovr</Ovr>
							</th>
						</tr>
					</thead>
					<tbody>
						{(
							[
								["This season", NOW],
								["Last season", LAST],
								["2 seasons ago", BEFORE_LAST],
								["Before that", 0],
							] as const
						).map(([label, weight]) => (
							<tr key={label}>
								<td>{label}</td>
								<td className="text-end">{weight}</td>
								<td className="text-end">
									{Math.round(100 * weight * 0.5) / 100}
								</td>
							</tr>
						))}
					</tbody>
				</table>
				<p>
					The worst players add almost nothing. Draft picks and players who were
					just drafted add nothing. Getting players back doesn't lower the
					total, only time does.
				</p>

				<b>How many trades is too many?</b>
				<ul className="ps-3">
					<li>
						Good players traded in one season, with no trades the two seasons
						before: {FREE_IN_ONE_SEASON} is fine, {FREE_IN_ONE_SEASON + 1} is a
						penalty.
					</li>
					<li>
						Good players traded every season: {FREE_EVERY_SEASON} is fine,{" "}
						{FREE_EVERY_SEASON + 1} is a penalty.
					</li>
				</ul>

				<b>How bad is it?</b>
				<table className="table table-sm mb-2">
					<thead>
						<tr>
							<th>Points</th>
							<th className="text-end">Mood</th>
							{info.canRefuse ? (
								<th className="text-end">Odds to re-sign</th>
							) : null}
						</tr>
					</thead>
					<tbody>
						{EXAMPLE_TOTALS.map((total) => {
							const hit = info.factor * tradeMoodRaw(total);
							return (
								<tr key={total}>
									<td>{total}</td>
									<td className="text-end">{hit.toFixed(1)}</td>
									{info.canRefuse ? (
										<td className="text-end">
											50% → {Math.round(100 * shiftWilling(0.5, hit))}%
										</td>
									) : null}
								</tr>
							);
						})}
					</tbody>
				</table>
				<p className="mb-0">
					{info.factorLoyal !== undefined
						? `For players with the Loyal trait, it's ${info.factorLoyal / info.factor} times as bad. `
						: null}
					In a player's mood, it's the line "Worried {he}'ll be traded away".
				</p>
			</div>
		</HelpPopover>
	);
};
