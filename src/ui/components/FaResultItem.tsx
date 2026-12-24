import type { FaDayResultItem } from "../../common/types.ts";
import { helpers } from "../util/helpers.ts";

// One resolved item in the FA day results panel. Contested signings show the
// full roll: every team's mood (and offer, where there are any), odds and band,
// plus where it landed.
export const FaResultItem = ({ item }: { item: FaDayResultItem }) => {
	if (item.type === "refused") {
		return (
			<div className="text-body-secondary">
				{item.name} refused to negotiate with {item.abbrev}
			</div>
		);
	}
	if (item.type === "ineligible") {
		return (
			<div className="text-body-secondary">
				{item.abbrev} couldn't afford {item.name}
			</div>
		);
	}
	if (item.type === "choice") {
		// Old realistic-mode signings: not shown.
		return null;
	}
	if (item.type === "unopposed") {
		return (
			<div>
				<a href={helpers.leagueUrl(["player", item.pid])}>{item.name}</a> →{" "}
				{item.abbrev} unopposed,{" "}
				{helpers.formatCurrency(item.amount / 1000, "M")} thru {item.exp}
			</div>
		);
	}
	return (
		<div className="mb-2">
			<div>
				<a href={helpers.leagueUrl(["player", item.pid])}>{item.name}</a> →{" "}
				<b>
					{item.teams.find((t) => t.tid === item.winnerTid)?.abbrev ?? "???"}
				</b>
				, {helpers.formatCurrency(item.amount / 1000, "M")} thru {item.exp} ·
				rolled <b>{item.roll}</b>
			</div>
			{item.teams.map((t) => (
				<div
					key={t.tid}
					className={
						t.tid === item.winnerTid ? "text-success" : "text-body-secondary"
					}
				>
					{t.abbrev} · mood {t.mood >= 0 ? "+" : ""}
					{t.mood}
					{t.amount === undefined
						? null
						: ` · ${helpers.formatCurrency(t.amount / 1000, "M")}`}{" "}
					· {t.oddsPct}% · {t.lo}–{t.hi}
					{t.tid === item.winnerTid ? " ✓" : ""}
				</div>
			))}
		</div>
	);
};
