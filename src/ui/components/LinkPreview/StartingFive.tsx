import type { ReactNode } from "react";
import { helpers } from "../../util/helpers.ts";
import { lineupSlotOrder } from "../../../common/lineupSlots.ts";
import { Face, InjuryBadge } from "./parts.tsx";
import type { LinkPreviewTeamCard } from "../../../common/linkPreview.ts";

type Player = LinkPreviewTeamCard["players"][number];

const STATS = ["pts", "trb", "ast", "per"] as const;

// A STARTING FIVE (a team's quick look): 1 to 5 left to right, the point
// guard's end to the center's (lineupSlotOrder), each man's face and name
// over his position, Ovr/Pot and his PTS, TRB, AST and PER.
export const StartingFive = ({
	players,
	season,
	showRatings,
}: {
	players: Player[];
	season: number;
	showRatings: boolean;
}) => {
	const five = lineupSlotOrder(players, (p) => p.ratings.pos);
	const row = (label: string, cell: (p: Player) => ReactNode) => (
		<tr>
			<th>{label}</th>
			{five.map((p) => (
				<td key={p.pid}>{cell(p)}</td>
			))}
		</tr>
	);
	return (
		<table className="lp-five">
			<thead>
				<tr>
					<th />
					{five.map((p, i) => (
						<th key={p.pid}>
							<div className="lp-five-slot">{i + 1}</div>
							<Face pid={p.pid} season={season} className="lp-five-face" />
							<div className="lp-five-name">
								{p.lastName}
								<InjuryBadge
									injury={p.injury.gamesRemaining > 0 ? p.injury : undefined}
								/>
							</div>
						</th>
					))}
				</tr>
			</thead>
			<tbody>
				{row("Pos", (p) => p.ratings.pos)}
				{showRatings
					? row("Ovr/Pot", (p) => `${p.ratings.ovr}/${p.ratings.pot}`)
					: null}
				{STATS.map((stat) =>
					row(stat === "per" ? "PER" : stat.toUpperCase(), (p) =>
						helpers.roundStat((p.stats as any)[stat] ?? 0, stat),
					),
				)}
			</tbody>
		</table>
	);
};
