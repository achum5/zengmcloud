import clsx from "clsx";
import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { roundHalf } from "../../../common/getGameSpread.ts";
import { isCollegeGid } from "../../../common/college.ts";
import { getPeriodName } from "../../../common/getPeriodName.ts";
import { playsIn } from "../../../common/recapLength.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { toWorker } from "../../util/toWorker.ts";
import {
	PlayClip,
	prestageClip,
	warmClipCourt,
} from "../../views/LiveGame/gamecast/HighlightClip.tsx";
import { PictureSpace } from "../pictureControls.tsx";
import { bannerColors } from "../TeamBanner.tsx";
import { RankTag } from "../LeagueHub/GameCard.tsx";
import { spreadLine } from "../LeagueHub/spreadLine.ts";
import { recordOf, type UpcomingCardGame } from "../LeagueHub/UpcomingCard.tsx";
import { useHubTeam } from "../LeagueHub/hubTeams.ts";
import { boxUrl, PicLogo, Picture, teamVars } from "../LeagueHub/FrontPage.tsx";
import { formatTip } from "../../../common/tipTimes.ts";
import { NationalTag } from "../NationalTag.tsx";
import {
	StoryFace,
	StoryPlayer,
	useStoryTurn,
	type StorySlide,
} from "../StoryPlayer.tsx";
import type {
	RecapCardTeam,
	RecapLeader,
	RecapNight,
	RecapNightGame,
} from "../../../worker/util/nightlyRecap.ts";
import {
	clipOf,
	loadFeed,
	pickedOf,
	spanOf,
	type Feed,
	type Feeds,
} from "./feeds.ts";

// THE NIGHTLY RECAP AS A STORY (StoryPlayer.tsx), tapped through: the night,
// then each game, the biggest first - about half a minute of its highlights
// on the 3D court, its headline in the night's written recap, its score by
// period, each side's best men - then the night's top performers.

// The 3D court set up only once its slide has been up this long: not for
// each slide tapped straight past.
const SETTLE_MS = 450;
// A game's highlights on its slide: about half a minute of its best plays
// (Alex 12-21), cut from its reel as the recap cuts them.
const STORY_PLAYS = playsIn(30);
// How many of the night's best lines it ends on.
const TOP_SHOWN = 9;

const winnerOf = (game: RecapNightGame) => {
	const [home, away] = game.teams;
	return away.pts > home.pts ? away : home;
};

// THE GAME'S HIGHLIGHTS ON ITS SLIDE: STORY_PLAYS of its best (its play of
// the game among them), cut from its reel - shown again only the shot that
// won it, or tied it late to force overtime (Alex 12-21): every other line
// marked not to be (see the court's Fx noReplay). One cut a feed, the same
// for the court that stages it ahead and the one that shows it.
type StoryClip = { events: any[]; start: number; end: number };
const storyClips = new WeakMap<Feed, StoryClip | null>();
const storyClipOf = (feed: Feed, mvp: number | undefined) => {
	let got = storyClips.get(feed);
	if (got === undefined) {
		const picked = pickedOf(feed, STORY_PLAYS, mvp);
		if (picked.length === 0) {
			got = null;
		} else {
			const clip = clipOf(feed, picked);
			const [start, end] = spanOf(clip);
			const again = clip.plays.filter((p) => p.winner === "won");
			got = {
				events: clip.events.map((e, i) =>
					again.some((p) => i >= p.from && i < p.to)
						? e
						: { ...e, replay: false },
				),
				start,
				end,
			};
		}
		storyClips.set(feed, got);
	}
	return got;
};

// (undefined: on its way. null: none to show.)
const usePlay = (feeds: Feeds, game: RecapNightGame) => {
	const [got, setGot] = useState<
		(StoryClip & { initialBoxScore: any }) | null | undefined
	>();
	useEffect(() => {
		let live = true;
		void loadFeed(feeds, game.gid).then((feed) => {
			if (!live) {
				return;
			}
			const clip = feed ? storyClipOf(feed, game.mvp) : null;
			setGot(
				feed && clip
					? { ...clip, initialBoxScore: feed.initialBoxScore }
					: null,
			);
		});
		return () => {
			live = false;
		};
	}, [feeds, game.gid, game.mvp]);
	return got;
};

// The next game's highlights fetched and staged while this slide is up.
const useAhead = (feeds: Feeds, next: RecapNightGame | undefined) => {
	const { gender } = useLocal(["gender"]);
	useEffect(() => {
		if (!next) {
			return;
		}
		let live = true;
		void loadFeed(feeds, next.gid).then((feed) => {
			const clip = feed ? storyClipOf(feed, next.mvp) : null;
			if (!live || !feed || !clip) {
				return;
			}
			prestageClip(clip.events, feed.initialBoxScore, gender, {
				from: clip.start,
				to: clip.end - 1,
				rank: 1,
			}).catch(() => {});
		});
		return () => {
			live = false;
		};
	}, [feeds, next, gender]);
};

const Play = ({
	feeds,
	game,
	none,
}: {
	feeds: Feeds;
	game: RecapNightGame;
	// In its place when there are none.
	none: ReactNode;
}) => {
	const play = usePlay(feeds, game);
	const [settled, setSettled] = useState(false);
	useEffect(() => {
		const id = setTimeout(() => setSettled(true), SETTLE_MS);
		return () => {
			clearTimeout(id);
		};
	}, []);
	// (Held till the court has the play to show: never run under a picture
	// still dark.)
	const [showable, setShowable] = useState(false);
	const [failed, setFailed] = useState(false);
	if (play === null || failed) {
		return none;
	}
	// (Its controls its own, as a 3D play on a story slide's are: `sr-own`.)
	return (
		<div className="sr-clip sr-own">
			{play && settled ? (
				<PlayClip
					events={play.events}
					start={play.start}
					end={play.end}
					initialBoxScore={play.initialBoxScore}
					held={!showable}
					flush
					onShowable={() => setShowable(true)}
					onFail={() => setFailed(true)}
				/>
			) : (
				<PictureSpace flush />
			)}
		</div>
	);
};

// "Final", "Final/OT", "Final/2OT".
const finalText = (overtimes: number) =>
	overtimes <= 0
		? "Final"
		: overtimes === 1
			? "Final/OT"
			: `Final/${overtimes}OT`;

// HOW EVERY SLIDE IS LAID OUT: its picture, then its words - on a phone the
// picture edge to edge across the top and the words under it, scrolled when
// there are more of them than fit (the picture stays put); on a computer
// side by side, `lead` under the picture and the rest beside them. The
// night, a game, its best men: each the same, so the eye never has to look
// for its place again.
const Slide = ({
	view,
	lead,
	children,
	tall = false,
}: {
	view: ReactNode;
	lead?: ReactNode;
	children: ReactNode;
	// A picture that takes its whole side on a computer (a man's), not only
	// its own height (the court's).
	tall?: boolean;
}) => (
	<div className="rs-split">
		<div className={clsx("rs-view", { "rs-view-tall": tall })}>{view}</div>
		<div className="rs-scroll">
			{lead ? <div className="rs-under">{lead}</div> : null}
			<div className="rs-side">{children}</div>
		</div>
	</div>
);

// A MAN AS A SLIDE'S PICTURE: his whole face standing at the right on his
// team's color, its logo faint behind, the words beside him.
const Man = ({
	p,
	t,
	season,
	children,
}: {
	p: RecapLeader | undefined;
	t: RecapCardTeam;
	season: number;
	children: ReactNode;
}) => (
	<div className="rs-man" style={teamVars(t.colors)}>
		<PicLogo url={t.imgURL} />
		{p ? (
			<div className="rs-man-pic">
				<Picture pid={p.pid} season={season} tid={t.tid} />
			</div>
		) : null}
		<div className="rs-man-words">{children}</div>
	</div>
);

// The man a game is remembered by: the one on the side that won it that its
// headline names, or that side's best.
const manOf = (game: RecapNightGame) => {
	const t = winnerOf(game);
	const named = t.leaders.find((p) =>
		game.headline?.includes(p.name.slice(p.name.indexOf(" ") + 1)),
	);
	return { t, p: named ?? t.leaders[0] };
};

// A side's name by itself: a school goes by its own ("Duke"), a pro team by
// its team's ("Knicks").
const sideName = (game: RecapNightGame, t: RecapCardTeam) =>
	isCollegeGid(game.gid) ? t.region : t.name;

const Logo = ({ url }: { url: string | undefined }) => (
	<span className="rs-logo">{url ? <img src={url} alt="" /> : null}</span>
);

// A final in a list of them: a side a line, the winner's bright.
const FinalTile = ({ game }: { game: RecapNightGame }) => {
	const [home, away] = game.teams;
	const winner = winnerOf(game);
	return (
		<span className="rs-tile">
			{[away, home].map((t) => (
				<span
					key={t.tid}
					className={clsx("rs-tile-side", { "rs-lost": t !== winner })}
				>
					<Logo url={t.imgURL} />
					<span className="rs-tile-name">
						<RankTag rank={t.rank} seed={t.seed} />
						{t.abbrev}
					</span>
					<span className="rs-tile-pts">{t.pts}</span>
				</span>
			))}
			{game.overtimes > 0 ? (
				<span className="rs-tile-tag">
					{finalText(game.overtimes).slice(6)}
				</span>
			) : null}
		</span>
	);
};

// THE SCOREBOARD: a side a line - its logo, its name and record, its points
// a period, its score. (Away over home, as every scoreboard has them.)
const Scoreboard = ({ game }: { game: RecapNightGame }) => {
	const [home, away] = game.teams;
	const regulation = game.numPeriods;
	const n = Math.max(home.ptsQtrs.length, away.ptsQtrs.length, regulation);
	const labels = Array.from({ length: n }, (_, i) =>
		i < regulation
			? `${getPeriodName(regulation, true)}${i + 1}`
			: i === regulation
				? "OT"
				: `${i - regulation + 1}OT`,
	);
	const winner = winnerOf(game);
	return (
		<table className={clsx("rs-score", { "rs-score-long": n > 4 })}>
			<thead>
				<tr>
					<th>
						{finalText(game.overtimes)}
						{game.national ? <NationalTag tag={game.national} /> : null}
					</th>
					{labels.map((l) => (
						<th key={l}>{l}</th>
					))}
					<th />
				</tr>
			</thead>
			<tbody>
				{[away, home].map((t) => (
					<tr key={t.tid} className={t === winner ? undefined : "rs-lost"}>
						<th>
							<span className="rs-score-team">
								<Logo url={t.imgURL} />
								<span className="rs-score-words">
									<span className="rs-score-name">
										<RankTag rank={t.rank} seed={t.seed} />
										{n > 5 ? t.abbrev : sideName(game, t)}
									</span>
									{t.after ? (
										<span className="rs-score-record">
											{game.playoffs ? `Series ${t.after}` : t.after}
										</span>
									) : null}
								</span>
							</span>
						</th>
						{labels.map((l, i) => (
							<td key={l}>{t.ptsQtrs[i] ?? "-"}</td>
						))}
						<td className="rs-score-pts">{t.pts}</td>
					</tr>
				))}
			</tbody>
		</table>
	);
};

// How it went against the line and the total, and who was there ("NYK -1.5
// covered", "Under 219.5").
const Facts = ({ game }: { game: RecapNightGame }) => {
	const [home, away] = game.teams;
	const facts: string[] = [];
	if (game.occasion) {
		facts.push(game.occasion);
	}
	if (game.spread !== undefined && roundHalf(game.spread) !== 0) {
		const spread = roundHalf(game.spread);
		const diff = home.pts - away.pts - spread;
		const line = spreadLine(spread, home.abbrev, away.abbrev);
		const homeCovered = diff > 0;
		facts.push(
			diff === 0
				? `${line} push`
				: `${line} ${homeCovered === spread > 0 ? "covered" : "didn't cover"}`,
		);
	}
	if (game.total !== undefined) {
		const sum = home.pts + away.pts;
		facts.push(
			sum === game.total
				? `O/U ${game.total} push`
				: `${sum > game.total ? "Over" : "Under"} ${game.total}`,
		);
	}
	if (game.att !== undefined) {
		facts.push(`Att. ${helpers.numberWithCommas(game.att)}`);
	}
	return facts.length > 0 ? (
		<div className="rs-facts">
			{facts.map((fact) => (
				<span key={fact}>{fact}</span>
			))}
		</div>
	) : null;
};

// A man's name in a box score's room: "M. Sanders".
const shortName = (name: string) => {
	const space = name.indexOf(" ");
	return space > 0 ? `${name[0]}. ${name.slice(space + 1)}` : name;
};

// A box's columns, after the man's name.
type BoxCol = [string, (p: RecapLeader) => ReactNode];
const BOX_COLS: BoxCol[] = [
	["PTS", (p) => p.pts],
	["REB", (p) => p.trb],
	["AST", (p) => p.ast],
	["STL", (p) => p.stl],
	["BLK", (p) => p.blk],
	["FG", (p) => `${p.fg}-${p.fga}`],
	["3P", (p) => `${p.tp}-${p.tpa}`],
];

const PlayerLink = ({ p, short }: { p: RecapLeader; short?: boolean }) => (
	<a href={helpers.leagueUrl(["player", p.pid])}>
		{short ? shortName(p.name) : p.name}
	</a>
);

// THE GAME'S BOX: each side's best man on its color, his face on it, then
// the rest of its best under him - one set of columns down the whole of it.
const Box = ({
	sides,
	game,
	season,
}: {
	sides: RecapCardTeam[];
	game: RecapNightGame;
	season: number;
}) => (
	<table className="rs-box">
		<thead>
			<tr>
				<th />
				{BOX_COLS.map(([label]) => (
					<th key={label}>{label}</th>
				))}
			</tr>
		</thead>
		{sides.map((t) => (
			<tbody key={t.tid}>
				{t.leaders.map((p, i) => (
					<tr
						key={p.pid}
						className={i === 0 ? "rs-box-star" : undefined}
						style={i === 0 ? teamVars(t.colors) : undefined}
					>
						<td>
							{i === 0 ? (
								<>
									<span className="rs-box-pic">
										<Picture pid={p.pid} season={season} tid={t.tid} />
									</span>
									<span className="rs-box-star-name">
										<PlayerLink p={p} />
									</span>
									<span className="rs-box-star-team">{t.abbrev}</span>
								</>
							) : (
								<PlayerLink p={p} short />
							)}
						</td>
						{BOX_COLS.map(([label, value]) => (
							<td key={label}>{value(p)}</td>
						))}
					</tr>
				))}
			</tbody>
		))}
	</table>
);

const GameSlide = ({
	game,
	next,
	feeds,
	season,
}: {
	game: RecapNightGame;
	next: RecapNightGame | undefined;
	feeds: Feeds;
	season: number;
}) => {
	useAhead(feeds, next);
	const [home, away] = game.teams;
	const sides = [away, home].filter((t) => t.leaders.length > 0);
	const man = manOf(game);
	return (
		<Slide
			view={
				<Play
					key={game.gid}
					feeds={feeds}
					game={game}
					// (No plays to show: its best man instead.)
					none={
						<Man {...man} season={season}>
							{man.p ? <ManLine p={man.p} /> : null}
						</Man>
					}
				/>
			}
			lead={
				<>
					{game.headline ? (
						<h2 className="rs-headline">{game.headline}</h2>
					) : null}
					<Scoreboard game={game} />
					<Facts game={game} />
				</>
			}
		>
			<Box sides={sides} game={game} season={season} />
		</Slide>
	);
};

// A man's name and his line, beside him.
const ManLine = ({ p }: { p: RecapLeader }) => (
	<>
		<div className="rs-man-name">
			<PlayerLink p={p} />
		</div>
		<div className="rs-man-pts">
			{p.pts} <span>PTS</span>
		</div>
		<div className="rs-man-line">
			{p.trb} REB, {p.ast} AST
		</div>
		<div className="rs-man-line">
			{p.fg}-{p.fga} FG, {p.tp}-{p.tpa} 3P
		</div>
	</>
);

// "9 games" - "4 of 9 games" while it's still being played.
const gamesText = ({ games, left = 0 }: RecapNight) => {
	const n = games.length + left;
	return `${left > 0 ? `${games.length} of ` : ""}${n} ${n === 1 ? "game" : "games"}`;
};

// The night: its biggest game's best man, and every final of it, a tap from
// its slide - with their headlines while there's room for them. (The
// court's code fetched and readied while the cover is up, and the first
// game's play staged.)
const WITH_HEADLINES = 5;
const Cover = ({
	night,
	feeds,
	season,
}: {
	night: RecapNight;
	feeds: Feeds;
	season: number;
}) => {
	const turnTo = useStoryTurn();
	useAhead(feeds, night.games[0]);
	useEffect(() => {
		let up = true;
		warmClipCourt(() => up).catch(() => {});
		return () => {
			up = false;
		};
	}, []);
	const [first] = night.games;
	const few = night.games.length <= WITH_HEADLINES;
	return (
		<Slide
			tall
			view={
				<Man {...manOf(first!)} season={season}>
					<h2 className="rs-title">{night.when}</h2>
					{/* (Else it's in the list, by its final.) */}
					{!few && first!.headline ? (
						<div className="rs-man-head">{first!.headline}</div>
					) : null}
				</Man>
			}
		>
			<div className={clsx("rs-finals", { "rs-finals-few": few })}>
				{night.games.map((game) => (
					<button
						key={game.gid}
						type="button"
						className="rs-final"
						onClick={() => turnTo(`game${game.gid}`)}
					>
						<FinalTile game={game} />
						{few && game.headline ? (
							<span className="rs-final-head">{game.headline}</span>
						) : null}
					</button>
				))}
			</div>
		</Slide>
	);
};

// The night's best lines: the best of them all, then the rest.
const TOP_COLS = BOX_COLS.slice(0, 5);
// A name longer than there's room for whole beside them.
const LONG_NAME = 15;
const Top = ({
	lines,
	season,
}: {
	lines: { p: RecapLeader; t: RecapCardTeam; game: RecapNightGame }[];
	season: number;
}) => {
	const [first, ...rest] = lines;
	return (
		<Slide
			tall
			view={
				<Man p={first!.p} t={first!.t} season={season}>
					<ManLine p={first!.p} />
				</Man>
			}
		>
			<table className="rs-box rs-top">
				<thead>
					<tr>
						<th />
						{TOP_COLS.map(([label]) => (
							<th key={label}>{label}</th>
						))}
					</tr>
				</thead>
				<tbody>
					{rest.map(({ p, t, game }) => {
						const other = game.teams.find((o) => o !== t)!;
						return (
							<tr key={p.pid}>
								<td>
									<StoryFace
										pid={p.pid}
										season={season}
										team={{ imgURL: t.imgURL, colors: t.colors }}
									/>
									<span className="rs-top-who">
										<PlayerLink p={p} short={p.name.length > LONG_NAME} />
										<span className="rs-top-game">
											{t.abbrev} {t.pts}, {other.abbrev} {other.pts}
										</span>
									</span>
								</td>
								{TOP_COLS.map(([label, value]) => (
									<td key={label}>{value(p)}</td>
								))}
							</tr>
						);
					})}
				</tbody>
			</table>
		</Slide>
	);
};

// The night's games still to come: as its finals, each side's record where
// its score would be, when it tips.
const ToCome = ({ games }: { games: UpcomingCardGame[] }) => {
	const teamOf = useHubTeam();
	return (
		<div className="rs-page">
			<h2 className="rs-title">Still to come</h2>
			<div className="rs-finals rs-to-come">
				{games.map((game) => {
					const [home, away] = game.teams;
					const line = spreadLine(
						game.spread,
						teamOf(home.tid)?.abbrev ?? "",
						teamOf(away.tid)?.abbrev ?? "",
					);
					return (
						<div key={game.gid} className="rs-final">
							<span className="rs-tile">
								{[away, home].map((t) => (
									<span key={t.tid} className="rs-tile-side">
										<Logo url={teamOf(t.tid)?.imgURL} />
										<span className="rs-tile-name">
											<RankTag rank={t.rank} seed={t.seed} />
											{teamOf(t.tid)?.abbrev}
										</span>
										<span className="rs-tile-record">{recordOf(t)}</span>
									</span>
								))}
							</span>
							<span className="rs-tip">
								{game.tip !== undefined ? (
									<span>{formatTip(game.tip)}</span>
								) : null}
								{line ? <span className="rs-tip-line">{line}</span> : null}
							</span>
						</div>
					);
				})}
			</div>
		</div>
	);
};

// The way out to the whole recap video, on the night's own slides.
const FullRecap = ({ onClick }: { onClick: () => void }) => (
	<button
		type="button"
		className="sr-head-act"
		title="Full recap"
		aria-label="Full recap"
		onClick={onClick}
	>
		<svg viewBox="0 0 16 16" aria-hidden>
			<path d="M4.5 2.8v10.4L13 8z" fill="currentColor" />
		</svg>
	</button>
);

// A game's slide's way out: to its box score. (The story closed behind it:
// it may have been opened over that very page.)
const BoxScoreLink = ({
	game,
	season,
	onClick,
}: {
	game: RecapNightGame;
	season: number;
	onClick: () => void;
}) => {
	const [home] = game.teams;
	return (
		<a
			className="sr-head-act"
			href={boxUrl(home.abbrev, home.tid, season, game.gid)}
			title="Box score"
			aria-label="Box score"
			onClick={onClick}
		>
			<svg viewBox="0 0 16 16" aria-hidden>
				<path
					d="M9 2.5h4.5V7M13.5 2.5 7.5 8.5M11.5 9.5v3a1 1 0 0 1-1 1h-7a1 1 0 0 1-1-1v-7a1 1 0 0 1 1-1h3"
					fill="none"
					stroke="currentColor"
					strokeWidth="1.6"
					strokeLinecap="round"
					strokeLinejoin="round"
				/>
			</svg>
		</a>
	);
};

const buildSlides = (
	night: RecapNight,
	feeds: Feeds,
	season: number,
	toCome: UpcomingCardGame[],
	onClose: () => void,
	onFull: () => void,
): StorySlide[] => {
	const full = <FullRecap onClick={onFull} />;
	const slides: StorySlide[] = [
		{
			key: "cover",
			title: (
				<>
					Nightly Recap <span className="rs-count">{gamesText(night)}</span>
				</>
			),
			body: <Cover night={night} feeds={feeds} season={season} />,
			actions: full,
		},
	];
	night.games.forEach((game, i) => {
		slides.push({
			key: `game${game.gid}`,
			title: (
				<>
					{night.when}{" "}
					<span className="rs-count">
						{i + 1} of {night.games.length}
					</span>
				</>
			),
			actions: <BoxScoreLink game={game} season={season} onClick={onClose} />,
			body: (
				<GameSlide
					game={game}
					next={night.games[i + 1]}
					feeds={feeds}
					season={season}
				/>
			),
		});
	});

	const lines = night.games
		.flatMap((game) =>
			game.teams.flatMap((t) => t.leaders.map((p) => ({ p, t, game }))),
		)
		.sort((a, b) => b.p.gs - a.p.gs)
		.slice(0, TOP_SHOWN);
	if (lines.length > 0) {
		slides.push({
			key: "top",
			title: "Top performers",
			actions: full,
			body: <Top lines={lines} season={season} />,
		});
	}

	if (toCome.length > 0) {
		slides.push({
			key: "toCome",
			title: night.when,
			actions: full,
			body: <ToCome games={toCome} />,
		});
	}
	return slides;
};

// The stories' mark: panels one behind another, its first games' winners'.
const Stack = ({ night }: { night: RecapNight }) => (
	<span className="rs-stack" aria-hidden>
		{night.games
			.slice(0, 3)
			.map(winnerOf)
			.map((t, i) => (
				<span
					key={i}
					// (Whole class names: the build keeps only those it finds.)
					className={clsx(
						"rs-stack-panel",
						i === 0
							? "rs-stack-front"
							: i === 1
								? "rs-stack-mid"
								: "rs-stack-back",
					)}
					style={{ background: bannerColors(t.colors).bg }}
				>
					{i === 0 && t.imgURL ? <img src={t.imgURL} alt="" /> : null}
				</span>
			))
			.reverse()}
	</span>
);

// THE NIGHTLY RECAP'S PLACE ON A PAGE, the story its way in (Alex 12-21:
// the story the default, the video a tap from it): the story's own cover,
// small - its biggest game's best man on his team's color, the night by the
// stories' mark, and its first finals. The whole of it opens the story.
const COVER_GAMES = 4;
export const StoryCover = ({
	night,
	season,
	button = false,
	onOpen,
}: {
	night: RecapNight;
	season: number;
	// Just a button, in a page's bar: as much of it as there's room for, down
	// to the stories' mark (.rs-button).
	button?: boolean;
	onOpen: () => void;
}) => {
	const n = night.games.length;
	const stack = <Stack night={night} />;
	const go = (
		<span className="rs-cover-go">
			<span className="rs-cover-count">{gamesText(night)}</span>
			<svg viewBox="0 0 16 16" aria-hidden>
				<path
					d="M6 3l5 5-5 5"
					fill="none"
					stroke="currentColor"
					strokeWidth="2"
					strokeLinecap="round"
					strokeLinejoin="round"
				/>
			</svg>
		</span>
	);
	if (button) {
		return (
			<button
				type="button"
				className="rs-button"
				title="Nightly Recap"
				aria-label={`Nightly Recap, ${night.when}`}
				onClick={onOpen}
			>
				{stack}
				<span className="rs-kicker">Nightly Recap</span>
				{go}
			</button>
		);
	}
	const more = n - COVER_GAMES;
	return (
		<div className="rs-cover">
			<button
				type="button"
				className="rs-cover-open"
				title="Story"
				aria-label={`Nightly Recap, ${night.when}`}
				onClick={onOpen}
			/>
			<Man {...manOf(night.games[0]!)} season={season}>
				{stack}
				<div className="rs-man-line">Nightly Recap</div>
				<div className="rs-title">{night.when}</div>
				{go}
			</Man>
			<div className="rs-finals">
				{night.games.slice(0, COVER_GAMES).map((game) => (
					<div key={game.gid} className="rs-final">
						<FinalTile game={game} />
					</div>
				))}
			</div>
			{more > 0 ? <div className="rs-cover-more">+{more} more</div> : null}
		</div>
	);
};

const RecapStory = ({
	season,
	day,
	college = false,
	startGid,
	toCome,
	onFull,
	onClose,
}: {
	season: number;
	day: number;
	college?: boolean;
	// Opened on this game's slide.
	startGid?: number;
	// The night's games still to come.
	toCome?: UpcomingCardGame[];
	// To the whole recap video, the story closed.
	onFull: () => void;
	onClose: () => void;
}) => {
	const [night, setNight] = useState<RecapNight | null>(null);
	useEffect(() => {
		let live = true;
		(async () => {
			try {
				const got = (await toWorker("main", "getNightlyRecap", {
					season,
					day,
					...(college ? { college } : {}),
				})) as RecapNight | undefined;
				if (live) {
					setNight(got ?? { when: "", games: [] });
				}
			} catch (error) {
				console.error(error);
				if (live) {
					setNight({ when: "", games: [] });
				}
			}
		})();
		return () => {
			live = false;
		};
	}, [season, day, college]);
	// (The night's own.)
	// eslint-disable-next-line react-hooks/exhaustive-deps
	const feeds = useMemo((): Feeds => new Map(), [season, day, college]);

	// (As they stood when it opened: its slides don't move under a reader.)
	const [stillToCome] = useState(toCome ?? []);
	const onFullRef = useRef(onFull);
	onFullRef.current = onFull;
	const slides = useMemo(
		() =>
			night && night.games.length > 0
				? buildSlides(night, feeds, season, stillToCome, onClose, () =>
						onFullRef.current(),
					)
				: [],
		[night, feeds, season, stillToCome, onClose],
	);

	return (
		<StoryPlayer
			title="Nightly Recap"
			slides={slides}
			loading={night === null}
			startAt={startGid === undefined ? undefined : `game${startGid}`}
			empty="No games to recap."
			className="rs-story"
			dark
			onClose={onClose}
		/>
	);
};

export default RecapStory;
