import clsx from "clsx";
import { useState } from "react";
import { helpers } from "../../util/helpers.ts";
import { useBookTeams, TeamBar, teamUrl } from "./bookTeams.tsx";
import type { BetSlip } from "./betSlip.ts";
import type { Market } from "./offers.ts";
import { PriceCell } from "./PriceCell.tsx";

// A FUTURE OR AN AWARD, all who can win it by their price, the favorites till
// the rest are asked for.

const nameParts = (name: string): [string, string] => {
	const space = name.indexOf(" ");
	return space > 0 ? [name.slice(0, space), name.slice(space + 1)] : ["", name];
};

export const MarketBlock = ({
	college,
	limit,
	market,
	season,
	slip,
	untitled,
	wide,
}: {
	college: boolean;
	limit: number;
	market: Market;
	season: number;
	slip: BetSlip;
	untitled?: boolean;
	// As many columns as fit, down each in turn.
	wide?: boolean;
}) => {
	const { teamOf } = useBookTeams();
	const [all, setAll] = useState(false);
	const { rows, title } = market;
	if (rows.length === 0) {
		return null;
	}
	// (Not a button for the last one or two.)
	const cut = rows.length > limit + 2;
	const shown = cut && !all ? rows.slice(0, limit) : rows;
	return (
		<section className="sb-market">
			{untitled ? null : <h3>{title}</h3>}
			<div className={clsx("sb-market-rows", wide && "sb-market-wide")}>
				{shown.map((row) => {
					const abbrev = teamOf(row.tid)?.abbrev;
					const [first, last] = nameParts(row.name);
					return (
						<div key={row.key} className="sb-row">
							{row.pid === undefined ? (
								<TeamBar
									href={teamUrl(row.tid, abbrev)}
									name={row.name}
									tid={row.tid}
								/>
							) : (
								<TeamBar
									className="sb-bar-player"
									href={helpers.leagueUrl(
										college
											? ["player", row.pid, "college"]
											: ["player", row.pid],
									)}
									name={last}
									pid={row.pid}
									season={season}
									sub={`${first} · ${abbrev ?? ""}`}
									tid={row.tid}
								/>
							)}
							{row.offers.map((offer, i) => (
								<PriceCell key={i} offer={offer} slip={slip} />
							))}
						</div>
					);
				})}
			</div>
			{cut ? (
				<button
					type="button"
					className="sb-more"
					onClick={() => setAll((on) => !on)}
				>
					{all ? "Show fewer" : `All ${rows.length}`}
				</button>
			) : null}
		</section>
	);
};
