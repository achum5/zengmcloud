import clsx from "clsx";
import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { roundHalf } from "../../../common/getGameSpread.ts";
import { isCollegeGid } from "../../../common/college.ts";
import { getPeriodName } from "../../../common/getPeriodName.ts";
import { playsIn } from "../../../common/recapLength.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { useLogoOnColor } from "../../util/logoOnColor.ts";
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
import { shortStory } from "../LeagueHub/storyParts.ts";
import {
	Match,
	MatchMen,
	MatchTeam,
	type MatchMan,
} from "../LeagueHub/Match.tsx";
import { useHubTeam } from "../LeagueHub/hubTeams.ts";
import { bigNumbers, boxUrl } from "../LeagueHub/FrontPage.tsx";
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
const TOP_SHOWN = 10;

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

// HOW EVERY SLIDE IS LAID OUT: on a phone one column, `top` staying put and
// the rest scrolled under it; on a computer `lead` under `top`, and beside
// them the rest.
const Slide = ({
	top,
	lead,
	children,
}: {
	top?: ReactNode;
	lead: ReactNode;
	children: ReactNode;
}) => (
	<div className={clsx("rs-split", { "rs-split-top": top })}>
		{top ? <div className="rs-view">{top}</div> : null}
		<div className="rs-scroll">
			<div className="rs-under">{lead}</div>
			<div className="rs-side">{children}</div>
		</div>
	</div>
);

// A part of a slide, under its name.
const Part = ({
	title,
	className,
	children,
}: {
	title?: ReactNode;
	className?: string;
	children: ReactNode;
}) => (
	<section className={clsx("rs-part", className)}>
		{title ? <h3 className="rs-part-title">{title}</h3> : null}
		{children}
	</section>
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
const sideName = (gid: number, t: { region: string; name: string }) =>
	isCollegeGid(gid) ? t.region : t.name;
// (Its letters, when that's longer than there's room for by a score.)
const LONG_NAME = 13;
const shortSideName = (
	gid: number,
	t: { region: string; name: string; abbrev: string },
) => {
	const name = sideName(gid, t);
	return name.length > LONG_NAME ? t.abbrev : name;
};

// (On the story's ground, in the outline or the lighter version of it that
// shows there.)
const GROUND = "#161718";
const Logo = ({ url }: { url: string | undefined }) => {
	const shown = useLogoOnColor(url, GROUND);
	return (
		<span className="rs-logo">{shown ? <img src={shown} alt="" /> : null}</span>
	);
};

// Each side's best man in it, the side that won's the one it's remembered by.
const Men = ({ game, season }: { game: RecapNightGame; season: number }) => {
	const [home, away] = game.teams;
	const best = manOf(game);
	const manFor = (t: RecapCardTeam): MatchMan | undefined => {
		const p = t === best.t ? best.p : t.leaders[0];
		return (
			p && {
				pid: p.pid,
				name: p.name,
				cols: bigNumbers({ ...p, reb: p.trb }).slice(0, 3),
			}
		);
	};
	return (
		<MatchMen
			men={[manFor(home), manFor(away)]}
			season={season}
			tids={[home.tid, away.tid]}
		/>
	);
};

// THE NIGHT'S BIGGEST GAME, as the Daily Schedule's card has it (HubGame.tsx).
const BigGame = ({
	game,
	season,
}: {
	game: RecapNightGame;
	season: number;
}) => {
	const [home, away] = game.teams;
	const winner = winnerOf(game);
	const end = (t: RecapCardTeam) => (
		<MatchTeam
			colors={t.colors}
			home={t === home}
			logo={t.imgURL}
			lost={t !== winner}
			name={t.name}
			pts={t.pts}
			rank={t.rank}
			region={t.region}
			seed={t.seed}
		>
			<b>{t.after}</b>
		</MatchTeam>
	);
	return (
		<div className="hub-game rs-big">
			<Match
				mid={
					<>
						{game.playoffs ? <small>{seriesGame(home.after)}</small> : null}
						<span className="hub-match-tag">{finalText(game.overtimes)}</span>
						{game.national ? <NationalTag tag={game.national} /> : null}
					</>
				}
				teams={[end(away), end(home)]}
			/>
			<Men game={game} season={season} />
		</div>
	);
};

// TWO SIDES ACROSS A LINE, away's first: each one's logo over its name at its
// end, its score by it, and between them that it's over or when it tips.
type MatchSide = {
	tid: number;
	imgURL?: string;
	name: string;
	record?: string;
	rank?: number;
	seed?: number;
	pts?: number;
	lost?: boolean;
};
const MatchRow = ({
	sides: [away, home],
	children,
}: {
	sides: [MatchSide, MatchSide];
	children: ReactNode;
}) => {
	const side = (t: MatchSide) => (
		<span className="rs-match-side">
			<Logo url={t.imgURL} />
			<span className="rs-match-name">
				<RankTag rank={t.rank} seed={t.seed} />
				{t.name}
			</span>
			{t.record ? <span className="rs-match-record">{t.record}</span> : null}
		</span>
	);
	const pts = (t: MatchSide) =>
		t.pts === undefined ? null : (
			<span className={clsx("rs-match-pts", { "rs-lost": t.lost })}>
				{t.pts}
			</span>
		);
	return (
		<span className="rs-match">
			{side(away)}
			{pts(away)}
			<span className="rs-match-mid">{children}</span>
			{pts(home)}
			{side(home)}
		</span>
	);
};

// "Game 7", by where its series stands after it.
const seriesGame = (after: string) => {
	const played = after.split("-").reduce((sum, n) => sum + Number(n), 0);
	return played > 0 ? `Game ${played}` : null;
};

const FinalMatch = ({ game }: { game: RecapNightGame }) => {
	const [home, away] = game.teams;
	const winner = winnerOf(game);
	const side = (t: RecapCardTeam): MatchSide => ({
		tid: t.tid,
		imgURL: t.imgURL,
		name: shortSideName(game.gid, t),
		record: t.after,
		rank: t.rank,
		seed: t.seed,
		pts: t.pts,
		lost: t !== winner,
	});
	return (
		<MatchRow sides={[side(away), side(home)]}>
			<b>{finalText(game.overtimes)}</b>
			{game.playoffs ? <span>{seriesGame(home.after)}</span> : null}
			{game.national ? <NationalTag tag={game.national} /> : null}
		</MatchRow>
	);
};

// A final in a list of many: a side a line.
const FinalLines = ({ game }: { game: RecapNightGame }) => {
	const [home, away] = game.teams;
	const winner = winnerOf(game);
	return (
		<>
			{[away, home].map((t) => (
				<span
					key={t.tid}
					className={clsx("rs-line", { "rs-line-lost": t !== winner })}
				>
					<Logo url={t.imgURL} />
					<span className="rs-line-name">
						<RankTag rank={t.rank} seed={t.seed} />
						{shortSideName(game.gid, t)}
					</span>
					<span className="rs-line-pts">{t.pts}</span>
				</span>
			))}
			{game.overtimes > 0 ? (
				<span className="rs-line-tag">
					{finalText(game.overtimes).slice(6)}
				</span>
			) : null}
		</>
	);
};

// Its points a period.
const LineScore = ({ game }: { game: RecapNightGame }) => {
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
	return (
		<table className="rs-score">
			<thead>
				<tr>
					<th />
					{labels.map((l) => (
						<th key={l}>{l}</th>
					))}
					<th>T</th>
				</tr>
			</thead>
			<tbody>
				{[away, home].map((t) => (
					<tr key={t.tid}>
						<th>
							<Logo url={t.imgURL} />
							{t.abbrev}
						</th>
						{labels.map((l, i) => (
							<td key={l}>{t.ptsQtrs[i] ?? "-"}</td>
						))}
						<td>{t.pts}</td>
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

// A man's numbers, by what they are.
type Stat = [string, (p: RecapLeader) => ReactNode];
const STATS: Stat[] = [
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

const Face = ({
	p,
	t,
	season,
}: {
	p: RecapLeader;
	t: RecapCardTeam;
	season: number;
}) => (
	<StoryFace
		pid={p.pid}
		season={season}
		team={{ imgURL: t.imgURL, colors: t.colors }}
	/>
);

// A side's best men in the game's box score.
const Box = ({
	t,
	gid,
	season,
}: {
	t: RecapCardTeam;
	gid: number;
	season: number;
}) => (
	<Part className="rs-part-box">
		<table className="rs-box">
			<thead>
				<tr>
					<th>
						<span className="rs-part-title">
							<Logo url={t.imgURL} />
							{shortSideName(gid, t)}
						</span>
					</th>
					{STATS.map(([label]) => (
						<th key={label}>{label}</th>
					))}
				</tr>
			</thead>
			<tbody>
				{t.leaders.map((p) => (
					<tr key={p.pid}>
						<td>
							<span className="rs-box-man">
								<Face p={p} t={t} season={season} />
								<PlayerLink p={p} short />
							</span>
						</td>
						{STATS.map(([label, value]) => (
							<td key={label}>{value(p)}</td>
						))}
					</tr>
				))}
			</tbody>
		</table>
	</Part>
);

// THE NIGHT'S BEST LINES, a man a row.
type TopLine = { p: RecapLeader; t: RecapCardTeam; game: RecapNightGame };
const TopRows = ({ lines, season }: { lines: TopLine[]; season: number }) => (
	<>
		{lines.map(({ p, t, game }) => {
			const other = game.teams.find((o) => o !== t)!;
			return (
				<div key={p.pid} className="rs-top">
					<Face p={p} t={t} season={season} />
					<div>
						<div className="rs-top-game">
							{t.abbrev} {t.pts}, {other.abbrev} {other.pts}
						</div>
						<div className="rs-top-name">
							<PlayerLink p={p} />
						</div>
						<div className="rs-top-stats">
							{STATS.filter(
								([label]) => label !== "STL" && label !== "BLK",
							).map(([label, value]) => (
								<span key={label}>
									<small>{label}</small> {value(p)}
								</span>
							))}
						</div>
					</div>
				</div>
			);
		})}
	</>
);

const topLines = (night: RecapNight): TopLine[] =>
	night.games
		.flatMap((game) =>
			game.teams.flatMap((t) => t.leaders.map((p) => ({ p, t, game }))),
		)
		.sort((a, b) => b.p.gs - a.p.gs)
		.slice(0, TOP_SHOWN);

const Boxes = ({ game, season }: { game: RecapNightGame; season: number }) => {
	const [home, away] = game.teams;
	return (
		<>
			{[away, home]
				.filter((t) => t.leaders.length > 0)
				.map((t) => (
					<Box key={t.tid} t={t} gid={game.gid} season={season} />
				))}
		</>
	);
};

// A game's story, as short as the Daily Schedule's.
const STORY_CHARS = 170;
const Story = ({
	game,
	most = STORY_CHARS,
}: {
	game: RecapNightGame;
	most?: number;
}) => {
	const text = useMemo(
		() => shortStory(game.note ?? "", most, game.headline),
		[game.note, game.headline, most],
	);
	return (
		<>
			{game.headline ? <span className="rs-head">{game.headline}</span> : null}
			{text ? <span className="rs-text">{text}</span> : null}
		</>
	);
};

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
	return (
		<Slide
			top={
				<>
					<FinalMatch game={game} />
					<Play
						key={game.gid}
						feeds={feeds}
						game={game}
						// (No plays to show: its men instead.)
						none={
							<div className="hub-game">
								<Men game={game} season={season} />
							</div>
						}
					/>
				</>
			}
			lead={
				<>
					<Part className="rs-part-story">
						<Story game={game} />
					</Part>
					<Part className="rs-part-score">
						<LineScore game={game} />
						<Facts game={game} />
					</Part>
				</>
			}
		>
			<Boxes game={game} season={season} />
		</Slide>
	);
};

// "9 games" - "4 of 9 games" while it's still being played.
const gamesText = ({ games, left = 0 }: RecapNight) => {
	const n = games.length + left;
	return `${left > 0 ? `${games.length} of ` : ""}${n} ${n === 1 ? "game" : "games"}`;
};

// THE NIGHT: its biggest game, told, then every score, each a tap from its
// slide - on a computer the next few games' stories too, and on a night of few
// its best men; the only game's box, on a night of one. (The court's code
// fetched and readied while it's up, and the first game's play staged.)
const FEW_GAMES = 5;
const STORIES = 3;
// (Scores and men in the column of a night of few.)
const FEW_ROWS = 7;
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
	const [first, ...rest] = night.games;
	const few = night.games.length <= FEW_GAMES;
	const open = (game: RecapNightGame) => () => turnTo(`game${game.gid}`);
	const stories = rest.filter((game) => game.headline).slice(0, STORIES);
	return (
		<Slide
			lead={
				<>
					<button type="button" className="rs-lead" onClick={open(first!)}>
						<BigGame game={first!} season={season} />
						<span className="rs-lead-words">
							<Story game={first!} />
						</span>
					</button>
					{rest.length === 0 ? (
						<Part>
							<LineScore game={first!} />
							<Facts game={first!} />
						</Part>
					) : null}
					{stories.length > 0 ? (
						<Part title="Headlines" className="rs-stories">
							{stories.map((game) => {
								const { t, p } = manOf(game);
								return (
									<button
										key={game.gid}
										type="button"
										className="rs-row rs-story-row"
										onClick={open(game)}
									>
										{p ? <Face p={p} t={t} season={season} /> : null}
										<span>
											<Story game={game} most={110} />
										</span>
									</button>
								);
							})}
						</Part>
					) : null}
				</>
			}
		>
			{rest.length === 0 ? (
				<Boxes game={first!} season={season} />
			) : few ? (
				<>
					<Part title="Scores">
						{night.games.map((game, i) => (
							<button
								key={game.gid}
								type="button"
								className="rs-row"
								onClick={open(game)}
							>
								<FinalMatch game={game} />
								{i > 0 && game.headline ? (
									<span className="rs-row-head">{game.headline}</span>
								) : null}
							</button>
						))}
					</Part>
					<Part title="Top performers" className="rs-few-tops">
						<TopRows
							lines={topLines(night).slice(0, FEW_ROWS - night.games.length)}
							season={season}
						/>
					</Part>
				</>
			) : (
				<Part title="Scores" className="rs-part-lines">
					<div className="rs-lines">
						{night.games.map((game) => (
							<button key={game.gid} type="button" onClick={open(game)}>
								<FinalLines game={game} />
							</button>
						))}
					</div>
				</Part>
			)}
		</Slide>
	);
};

// The night's games still to come.
const ToCome = ({ games }: { games: UpcomingCardGame[] }) => {
	const teamOf = useHubTeam();
	return (
		<div className="rs-page">
			<Part className="rs-to-come">
				{games.map((game) => {
					const [home, away] = game.teams;
					const line = spreadLine(
						game.spread,
						teamOf(home.tid)?.abbrev ?? "",
						teamOf(away.tid)?.abbrev ?? "",
					);
					const side = (t: (typeof game.teams)[number]): MatchSide => {
						const info = teamOf(t.tid);
						return {
							tid: t.tid,
							imgURL: info?.imgURL,
							name: info
								? shortSideName(game.gid, {
										region: info.region ?? info.abbrev,
										name: info.name ?? info.abbrev,
										abbrev: info.abbrev,
									})
								: "",
							record: recordOf(t),
							rank: t.rank,
							seed: t.seed,
						};
					};
					return (
						<div key={game.gid} className="rs-row">
							<MatchRow sides={[side(away), side(home)]}>
								{game.tip !== undefined ? (
									<span className="rs-match-tip">{formatTip(game.tip)}</span>
								) : null}
								{line ? <span>{line}</span> : null}
								{game.national ? <NationalTag tag={game.national} /> : null}
							</MatchRow>
						</div>
					);
				})}
			</Part>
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

// A game's slide's way out: to its box score.
const BoxScoreLink = ({
	game,
	season,
}: {
	game: RecapNightGame;
	season: number;
}) => {
	const [home] = game.teams;
	return (
		<a
			className="sr-head-act"
			href={boxUrl(home.abbrev, home.tid, season, game.gid)}
			title="Box score"
			aria-label="Box score"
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
					{night.when} <span className="rs-count">{gamesText(night)}</span>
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
			actions: <BoxScoreLink game={game} season={season} />,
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

	const lines = topLines(night);
	if (lines.length > 0) {
		slides.push({
			key: "top",
			title: "Top performers",
			actions: full,
			body: (
				<div className="rs-page">
					<Part className="rs-tops">
						<TopRows lines={lines} season={season} />
					</Part>
				</div>
			),
		});
	}

	if (toCome.length > 0) {
		slides.push({
			key: "toCome",
			title: "Still to come",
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
// the story the default, the video a tap from it): its biggest game's picture,
// the night by the stories' mark, and its first finals. The whole of it opens the story.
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
		<div className="rs-cover" data-bs-theme="dark">
			<button
				type="button"
				className="rs-cover-open"
				title="Story"
				aria-label={`Nightly Recap, ${night.when}`}
				onClick={onOpen}
			/>
			<BigGame game={night.games[0]!} season={season} />
			<div className="rs-cover-words">
				{stack}
				<span>
					<b>Nightly Recap</b>
					<span>{night.when}</span>
				</span>
				{go}
			</div>
			<div className="rs-lines">
				{night.games.slice(0, COVER_GAMES).map((game) => (
					<div key={game.gid}>
						<FinalLines game={game} />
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
					...(startGid === undefined ? {} : { gid: startGid }),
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
	}, [season, day, college, startGid]);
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
