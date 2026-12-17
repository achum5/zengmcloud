import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { usePlayerFace } from "../../util/playerFaces.ts";
import { PlayerPicture } from "../PlayerPicture.tsx";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import type {
	LinkPreviewPlayer,
	LinkPreviewScore,
	LinkPreviewTile,
} from "../../../common/linkPreview.ts";

// WHAT THE QUICK LOOKS SHARE (see LinkPreview): a man's face, his name
// short, and a man as a line of a team.

export const Face = ({
	pid,
	season,
	className = "lp-face",
}: {
	pid: number;
	season: number;
	className?: string;
}) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, season, lid);
	return (
		<span className={className}>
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

// "Kon Knueppel" -> "K. Knueppel".
export const shortName = (name: string) => {
	const i = name.indexOf(" ");
	return i > 0 ? `${name[0]}. ${name.slice(i + 1)}` : name;
};

const stat = (x: number, averages: boolean) =>
	averages ? helpers.roundStat(x, "pts") : String(Math.round(x));

export const InjuryBadge = ({
	injury,
}: {
	injury: LinkPreviewPlayer["injury"];
}) =>
	injury ? (
		<span
			className="badge bg-danger badge-injury"
			title={`${injury.type}, out ${injury.gamesRemaining} more`}
		>
			{injury.gamesRemaining}
		</span>
	) : null;

// A man on two short lines: his face, his name (and his position and
// rating, "PG · 62 ovr"), and his line in a game ("41 PTS 5 REB 7 AST") or
// his averages ("27.5 P 7.3 R 2.0 A", and his PER when he has one).
export const PlayerLine = ({
	p,
	season,
	averages,
	showPos,
}: {
	p: LinkPreviewPlayer;
	season: number;
	averages: boolean;
	showPos?: boolean;
}) => {
	const { challengeNoRatings } = useLocal(["challengeNoRatings"]);
	return (
		<div className="lp-man">
			<Face pid={p.pid} season={season} />
			<div className="lp-man-words">
				<div className="lp-man-name">
					<span className="lp-name">{shortName(p.name)}</span>
					{showPos && p.pos ? (
						<span className="lp-pos">
							{p.pos}
							{p.ovr !== undefined && !challengeNoRatings
								? ` · ${p.ovr} ovr`
								: null}
						</span>
					) : null}
					<InjuryBadge injury={p.injury} />
				</div>
				<div className="lp-man-line">
					{/* (Averages as the roster has them, "27.5 P 7.3 R 2.0 A": they
					fit half a card.) */}
					<b>{stat(p.pts, averages)}</b> {averages ? "P" : "PTS"}{" "}
					<b>{stat(p.trb, averages)}</b> {averages ? "R" : "REB"}{" "}
					<b>{stat(p.ast, averages)}</b> {averages ? "A" : "AST"}
					{p.per !== undefined ? (
						<>
							{" "}
							<b>{helpers.roundStat(p.per, "per")}</b> PER
						</>
					) : null}
				</div>
			</div>
		</div>
	);
};

// A man under a heading (an award, a pick, what a side got): his face, the
// heading small, his name, a line under it.
export const Tile = ({
	tile,
	season,
}: {
	tile: LinkPreviewTile;
	season: number;
}) => (
	<div className="lp-man">
		{tile.pid !== undefined ? <Face pid={tile.pid} season={season} /> : null}
		<div className="lp-man-words">
			{tile.label ? <div className="lp-tile-label">{tile.label}</div> : null}
			<div className="lp-man-name">
				<span className="lp-name">{tile.name}</span>
			</div>
			{tile.sub ? <div className="lp-man-line">{tile.sub}</div> : null}
		</div>
	</div>
);

// A game on one line, away @ home: each side's logo, abbrev, record and
// score (the loser's dimmed), or when it's on; a heading before it ("G3", a
// season). Its cells line up in its list's columns (.lp-scores).
export const ScoreLine = ({ game }: { game: LinkPreviewScore }) => {
	const side = (t: LinkPreviewScore["teams"][number]) => {
		const lost = t.pts !== undefined && !t.won;
		return (
			<>
				<span
					className={lost ? "lp-score-team lp-score-lost" : "lp-score-team"}
				>
					<TeamLogoInline
						imgURL={t.imgURL}
						imgURLSmall={t.imgURLSmall}
						includePlaceholderIfNoLogo
						size={16}
					/>
					{t.abbrev}
				</span>
				<span className="lp-score-rec">{t.record}</span>
				<span className={lost ? "lp-score-pts lp-score-lost" : "lp-score-pts"}>
					{t.pts}
				</span>
			</>
		);
	};
	return (
		<div className="lp-score">
			<span className="lp-score-label">{game.label}</span>
			{side(game.teams[0])}
			<span className="lp-score-at">@</span>
			{side(game.teams[1])}
			<span className="lp-score-when">{game.when ?? game.overtime}</span>
		</div>
	);
};
