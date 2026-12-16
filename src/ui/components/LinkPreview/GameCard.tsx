import clsx from "clsx";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { usePlayerFace } from "../../util/playerFaces.ts";
import { PlayerPicture } from "../PlayerPicture.tsx";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { RankTag } from "../SchoolRank.tsx";
import { formatGameDate } from "../../../common/calendarDates.ts";
import type {
	LinkPreviewGame,
	LinkPreviewPlayer,
	LinkPreviewTeam,
} from "../../../common/linkPreview.ts";

// A GAME AT A GLANCE (a link's quick look, see LinkPreview): the score by
// period and each side's best three with their lines, or before tip-off the
// time, records, line and each side's three best with their averages.

const Face = ({ pid, season }: { pid: number; season: number }) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, season, lid);
	return (
		<span className="lp-face">
			{face && (face.face || face.imgURL) ? (
				<PlayerPicture
					face={face.face}
					imgURL={face.imgURL}
					colors={face.colors}
					jersey={face.jersey}
					tid={face.tid}
					season={season}
				/>
			) : null}
		</span>
	);
};

const record = (t: LinkPreviewTeam) =>
	t.won === undefined || t.lost === undefined
		? undefined
		: helpers.formatTeamRecord({ ...t, won: t.won, lost: t.lost });

const stat = (x: number, averages: boolean) =>
	averages ? helpers.roundStat(x, "pts") : String(Math.round(x));

const Players = ({
	averages,
	season,
	t,
}: {
	averages: boolean;
	season: number;
	t: LinkPreviewTeam;
}) => (
	<table className="lp-players">
		<thead>
			<tr>
				<th>{t.abbrev}</th>
				<th>{averages ? "PPG" : "PTS"}</th>
				<th>{averages ? "RPG" : "REB"}</th>
				<th>{averages ? "APG" : "AST"}</th>
			</tr>
		</thead>
		<tbody>
			{t.players.map((p: LinkPreviewPlayer) => (
				<tr key={p.pid}>
					<td className="lp-player">
						<Face pid={p.pid} season={season} />
						<span className="lp-name">{p.name}</span>
						{p.pos ? <span className="lp-pos">{p.pos}</span> : null}
						{p.injury ? (
							<span
								className="badge bg-danger badge-injury"
								title={`${p.injury.type}, out ${p.injury.gamesRemaining} more`}
							>
								{p.injury.gamesRemaining}
							</span>
						) : null}
					</td>
					<td>{stat(p.pts, averages)}</td>
					<td>{stat(p.trb, averages)}</td>
					<td>{stat(p.ast, averages)}</td>
				</tr>
			))}
		</tbody>
	</table>
);

// The favorite's line, "PHO -7", or a pick'em's, "PK".
const lineText = (game: LinkPreviewGame) => {
	if (game.spread === undefined) {
		return undefined;
	}
	if (game.spread === 0) {
		return "PK";
	}
	const favorite = game.teams[game.spread > 0 ? 0 : 1];
	return `${favorite.abbrev} -${Math.abs(game.spread).toLocaleString("en-US", {
		maximumFractionDigits: 1,
	})}`;
};

export const GameCard = ({
	game,
	simTime,
}: {
	game: LinkPreviewGame;
	simTime?: string;
}) => {
	const final = game.status === "final";
	// Away over home, as the scores bar has them.
	const rows = [game.teams[1], game.teams[0]];
	const periods = final
		? Math.max(...rows.map((t) => t.ptsQtrs?.length ?? 0))
		: 0;
	const winnerPts = final ? Math.max(...rows.map((t) => t.pts ?? 0)) : 0;
	const when = game.date
		? formatGameDate(game.date, "shortWithYear")
		: game.day !== undefined
			? `Day ${game.day}`
			: String(game.season);
	const line = lineText(game);
	const showPlayers = rows.some((t) => t.players.length > 0);

	return (
		<>
			<div className="lp-head">
				<span className="lp-status">
					{final
						? `Final${game.overtime ? `/${game.overtime}` : ""}`
						: game.status === "live"
							? "Live"
							: when}
				</span>
				<span className="lp-when">
					{final || game.status === "live"
						? when
						: [simTime, game.network].filter(Boolean).join(" · ")}
				</span>
			</div>
			<table className="lp-score">
				{final && periods > 0 ? (
					<thead>
						<tr>
							<th />
							{Array.from({ length: periods }, (_, i) => (
								<th key={i}>
									{i < game.numPeriods
										? i + 1
										: `${i - game.numPeriods > 0 ? i - game.numPeriods + 1 : ""}OT`}
								</th>
							))}
							<th>T</th>
						</tr>
					</thead>
				) : null}
				<tbody>
					{rows.map((t) => (
						<tr
							key={t.tid}
							className={clsx(final && t.pts !== winnerPts && "lp-lost")}
						>
							<td className="lp-team">
								<TeamLogoInline
									imgURL={t.imgURL}
									imgURLSmall={t.imgURLSmall}
									includePlaceholderIfNoLogo
									size={20}
								/>
								<RankTag rank={t.rank} seed={t.playoffs?.seed} />
								<span className="lp-abbrev">{t.abbrev}</span>
								<span className="lp-record">
									{t.playoffs && game.playoffs
										? `${t.playoffs.won}-${t.playoffs.lost}`
										: record(t)}
								</span>
							</td>
							{final
								? Array.from({ length: periods }, (_, i) => (
										<td key={i}>{t.ptsQtrs?.[i] ?? ""}</td>
									))
								: null}
							{final ? <td className="lp-pts">{t.pts}</td> : null}
						</tr>
					))}
				</tbody>
			</table>
			{!final && (line || game.total !== undefined) ? (
				<div className="lp-line">
					{[line, game.total !== undefined ? `O/U ${game.total}` : undefined]
						.filter(Boolean)
						.join(" · ")}
				</div>
			) : null}
			{showPlayers
				? rows.map((t) =>
						t.players.length > 0 ? (
							<Players
								key={t.tid}
								averages={!final}
								season={game.season}
								t={t}
							/>
						) : null,
					)
				: null}
		</>
	);
};
