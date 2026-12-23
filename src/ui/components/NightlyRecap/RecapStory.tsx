import clsx from "clsx";
import {
	useEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type CSSProperties,
	type ReactNode,
} from "react";
import { roundHalf } from "../../../common/getGameSpread.ts";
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
import { colorwayVars, RankTag, Side } from "../LeagueHub/GameCard.tsx";
import { spreadLine } from "../LeagueHub/spreadLine.ts";
import { recordOf, type UpcomingCardGame } from "../LeagueHub/UpcomingCard.tsx";
import { useHubTeam } from "../LeagueHub/hubTeams.ts";
import { boxUrl, useColorsOf } from "../LeagueHub/FrontPage.tsx";
import { formatTip } from "../../../common/tipTimes.ts";
import { NationalTag } from "../NationalTag.tsx";
import { StoryFace, StoryPlayer, type StorySlide } from "../StoryPlayer.tsx";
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
// then each game, the biggest first - its final, its headline in the night's
// written recap, about half a minute of its highlights on the 3D court, each
// side's best line
// - then the night's top performers.

// The 3D court set up only once its slide has been up this long: not for
// each slide tapped straight past.
const SETTLE_MS = 450;
// A game's highlights on its slide: about half a minute of its best plays
// (Alex 12-21), cut from its reel as the recap cuts them.
const STORY_PLAYS = playsIn(30);
// How many of the night's best lines its last slide shows.
const TOP_SHOWN = 5;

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

const Play = ({ feeds, game }: { feeds: Feeds; game: RecapNightGame }) => {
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
		return null;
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

// A side's words on a final's card: the hub's (its city, its name, its
// score and record) on the slide of its game, its abbreviation and score on
// the cover's row.
const Words = ({
	t,
	side,
	lost,
	row,
	playoffs,
}: {
	t: RecapCardTeam;
	side: "away" | "home";
	lost: boolean;
	row: boolean;
	playoffs: boolean;
}) => (
	<div
		className={clsx(
			"lh-gc-team",
			side === "home" ? "lh-gc-team-home" : "lh-gc-team-away",
			{ lost },
		)}
	>
		{row ? (
			<div className="lh-gc-scoreline rs-row-line">
				<div className="rs-row-abbrev">
					<RankTag rank={t.rank} seed={t.seed} />
					{t.abbrev}
				</div>
				<div className="lh-gc-score">{t.pts}</div>
			</div>
		) : (
			<>
				<div className="lh-gc-region">
					<RankTag rank={t.rank} seed={t.seed} />
					{t.region}
				</div>
				<div
					className={clsx("lh-gc-name", {
						"lh-gc-name-long": t.name.length >= 8,
						"lh-gc-name-xlong": t.name.length >= 11,
					})}
				>
					{t.name}
				</div>
				<div className="lh-gc-scoreline">
					<div className="lh-gc-score">{t.pts}</div>
					{t.after ? (
						<div className="lh-gc-record">
							{playoffs ? `Series ${t.after}` : t.after}
						</div>
					) : null}
				</div>
			</>
		)}
	</div>
);

// A final as the Daily Schedule's game cards have it (GameCard.tsx): each
// half in its team's colors, meeting on a slant, how it ended on a dark tab
// over the seam - a slim row of it on the cover. (Not a link: a tap on it
// turns the page.)
const FinalCard = ({
	game,
	row = false,
}: {
	game: RecapNightGame;
	row?: boolean;
}) => {
	const [home, away] = game.teams;
	const winner = winnerOf(game);
	const line =
		game.spread === undefined
			? undefined
			: spreadLine(roundHalf(game.spread), home.abbrev, away.abbrev);
	return (
		<div
			className={clsx("lh-gc-card", row ? "rs-card-row" : "rs-card")}
			style={colorwayVars(away.colors, home.colors)}
		>
			<Side t={away} side="away" colors={away.colors} logo={away.imgURL} />
			<Words
				t={away}
				side="away"
				lost={winner !== away}
				row={row}
				playoffs={game.playoffs}
			/>
			<div className="lh-gc-mid">
				{!row && game.national ? (
					<div className="lh-gc-net">
						<NationalTag tag={game.national} />
					</div>
				) : null}
				<div className="lh-gc-final">
					{row
						? game.overtimes > 0
							? finalText(game.overtimes).slice(6)
							: "F"
						: finalText(game.overtimes)}
				</div>
				{!row && line ? (
					<div className="lh-gc-line" title="Pregame spread">
						{line}
					</div>
				) : null}
			</div>
			<Words
				t={home}
				side="home"
				lost={winner !== home}
				row={row}
				playoffs={game.playoffs}
			/>
			<Side t={home} side="home" colors={home.colors} logo={home.imgURL} />
		</div>
	);
};

// THE REST OF THE BOX SCORE'S BANNER, under the game's card: the score by
// period, how it went against the card's line and the total ("Spread WAS
// covered", "O/U 224.5 Over"), and who was there.
const Board = ({ game }: { game: RecapNightGame }) => {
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
	const bets: [string, string][] = [];
	if (game.spread !== undefined) {
		const spread = roundHalf(game.spread);
		const diff = home.pts - away.pts - spread;
		bets.push([
			"Spread",
			diff === 0 ? "Push" : `${(diff > 0 ? home : away).abbrev} covered`,
		]);
	}
	if (game.total !== undefined) {
		const sum = home.pts + away.pts;
		bets.push([
			`O/U ${game.total}`,
			sum === game.total ? "Push" : sum > game.total ? "Over" : "Under",
		]);
	}
	if (game.att !== undefined) {
		bets.push(["Att.", helpers.numberWithCommas(game.att)]);
	}
	const winner = winnerOf(game);
	return (
		<div className="rs-board">
			<table className="rs-line">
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
						<tr key={t.tid} className={t === winner ? undefined : "rs-lost"}>
							<th>{t.abbrev}</th>
							{labels.map((l, i) => (
								<td key={l}>{t.ptsQtrs[i] ?? "-"}</td>
							))}
							<td className="rs-line-total">{t.pts}</td>
						</tr>
					))}
				</tbody>
			</table>
			{bets.length > 0 ? (
				<div className="rs-bets">
					{bets.map(([k, v]) => (
						<div key={k}>
							<span>{k}</span> <span className="rs-bet-result">{v}</span>
						</div>
					))}
				</div>
			) : null}
		</div>
	);
};

// A man's line on his team's colors, as its banner has them: his whole
// face, his name (the first small over the last), his team, and his
// points, rebounds and assists - in a list, his place in it first.
const LeaderBar = ({
	p,
	t,
	season,
	place,
}: {
	p: RecapLeader;
	t: RecapCardTeam;
	season: number;
	place?: number;
}) => {
	const { bg, fg, accent } = bannerColors(t.colors);
	const space = p.name.indexOf(" ");
	const first = space > 0 ? p.name.slice(0, space) : "";
	const last = space > 0 ? p.name.slice(space + 1) : p.name;
	return (
		<div
			className="rs-lead"
			style={
				{
					"--rs-bg": bg,
					"--rs-fg": fg,
					"--tb-accent": accent,
				} as CSSProperties
			}
		>
			<div className="tb-stripes rs-lead-stripes" aria-hidden>
				<span />
				<span />
				<span />
			</div>
			{place !== undefined ? (
				<div className="rs-lead-place">{place}</div>
			) : null}
			<StoryFace
				pid={p.pid}
				season={season}
				size="md"
				team={{ imgURL: t.imgURL, colors: t.colors }}
			/>
			<div className="rs-lead-who">
				<a href={helpers.leagueUrl(["player", p.pid])}>
					{first ? <div className="rs-lead-first">{first}</div> : null}
					<div className="rs-lead-last">{last}</div>
				</a>
				<div className="rs-lead-team">
					{t.rank !== undefined ? `${t.rank} ` : ""}
					{t.abbrev}
				</div>
			</div>
			<div className="rs-lead-stats">
				{(
					[
						[p.pts, "PTS"],
						[p.trb, "REB"],
						[p.ast, "AST"],
					] as const
				).map(([n, label]) => (
					<div key={label} className="rs-lead-stat">
						<div className="rs-lead-num">{n}</div>
						<div className="rs-lead-label">{label}</div>
					</div>
				))}
			</div>
		</div>
	);
};

// A man's name in a box score's room: "M. Sanders".
const shortName = (name: string) => {
	const space = name.indexOf(" ");
	return space > 0 ? `${name[0]}. ${name.slice(space + 1)}` : name;
};

// A box's columns, after the man's name.
const BOX_COLS: [string, (p: RecapLeader) => ReactNode][] = [
	["PTS", (p) => p.pts],
	["REB", (p) => p.trb],
	["AST", (p) => p.ast],
	["STL", (p) => p.stl],
	["BLK", (p) => p.blk],
	["FG", (p) => `${p.fg}-${p.fga}`],
	["3P", (p) => `${p.tp}-${p.tpa}`],
];

// HOW MANY OF EACH SIDE'S LINES FIT under the game's highlights: the
// picture is never cut or shrunk for them (Alex 12-21: its score bug cut
// off), the boxes take what room is left - whole rows, the best first.
// Short of two a side under their own heads (a phone's browser, its bars
// up), the sides share one table, each man by his team's logo.
const MAX_ROWS = 5;
const useRowsThatFit = (
	ref: { current: HTMLDivElement | null },
	sides: number,
) => {
	const [fit, setFit] = useState({ rows: MAX_ROWS, shared: false });
	useLayoutEffect(() => {
		const box = ref.current;
		if (!box || sides === 0) {
			return;
		}
		const measure = () => {
			const table = box.querySelector("table");
			const head = table?.querySelector("thead");
			const row = table?.querySelector("tbody tr");
			if (!head || !row) {
				return;
			}
			const headH = head.getBoundingClientRect().height;
			const rowH = row.getBoundingClientRect().height;
			const gap = Number.parseFloat(getComputedStyle(box).rowGap) || 0;
			const fits = (heads: number) => {
				const room =
					box.clientHeight - heads * headH - Math.max(0, heads - 1) * gap;
				const n = Math.floor((room + 0.5) / (sides * rowH));
				return Math.max(0, Math.min(MAX_ROWS, n));
			};
			const apart = fits(sides);
			setFit(
				apart >= 2
					? { rows: apart, shared: false }
					: { rows: fits(1), shared: true },
			);
		};
		measure();
		const observer = new ResizeObserver(measure);
		observer.observe(box);
		return () => {
			observer.disconnect();
		};
	}, [ref, sides]);
	return fit;
};

const BoxHead = ({ children }: { children?: ReactNode }) => (
	<tr>
		<th className="rs-box-team">{children}</th>
		{BOX_COLS.map(([label]) => (
			<th key={label}>{label}</th>
		))}
	</tr>
);

const BoxRow = ({ p, t }: { p: RecapLeader; t?: RecapCardTeam }) => (
	<tr>
		<td className="rs-box-name">
			{t?.imgURL ? <img src={t.imgURL} alt="" /> : null}
			<a href={helpers.leagueUrl(["player", p.pid])}>{shortName(p.name)}</a>
		</td>
		{BOX_COLS.map(([label, value]) => (
			<td key={label}>{value(p)}</td>
		))}
	</tr>
);

const TeamBox = ({ t, rows }: { t: RecapCardTeam; rows: number }) => {
	const { bg, fg } = bannerColors(t.colors);
	return (
		<table className="rs-box">
			<thead style={{ background: bg, color: fg }}>
				<BoxHead>
					{t.imgURL ? <img src={t.imgURL} alt="" /> : null}
					{t.rank !== undefined ? `${t.rank} ` : ""}
					{t.abbrev}
				</BoxHead>
			</thead>
			<tbody>
				{t.leaders.slice(0, rows).map((p) => (
					<BoxRow key={p.pid} p={p} />
				))}
			</tbody>
		</table>
	);
};

// Both sides in one table. (No room for even one man a side: kept to be
// measured, not seen.)
const SharedBox = ({
	sides,
	rows,
}: {
	sides: RecapCardTeam[];
	rows: number;
}) => (
	<table className={clsx("rs-box rs-box-shared", { invisible: rows === 0 })}>
		<thead>
			<BoxHead />
		</thead>
		<tbody>
			{sides.flatMap((t) =>
				t.leaders
					.slice(0, Math.max(1, rows))
					.map((p) => <BoxRow key={p.pid} p={p} t={t} />),
			)}
		</tbody>
	</table>
);

// A slide's heading: what it is small over it, big.
const Head = ({ kicker, title }: { kicker: ReactNode; title: ReactNode }) => (
	<>
		<div className="rs-kicker">{kicker}</div>
		<h2 className="rs-title">{title}</h2>
	</>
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
	const boxesRef = useRef<HTMLDivElement | null>(null);
	const sides = [away, home].filter((t) => t.leaders.length > 0);
	const { rows, shared } = useRowsThatFit(boxesRef, sides.length);
	return (
		<>
			<FinalCard game={game} />
			<Board game={game} />
			{game.occasion ? (
				<div className="rs-occasion">{game.occasion}</div>
			) : null}
			{game.headline ? <h2 className="rs-headline">{game.headline}</h2> : null}
			<Play key={game.gid} feeds={feeds} game={game} />
			<div className="rs-boxes" ref={boxesRef}>
				{shared ? (
					<SharedBox sides={sides} rows={rows} />
				) : (
					sides.map((t) => <TeamBox key={t.tid} t={t} rows={rows} />)
				)}
			</div>
		</>
	);
};

// "9 games" - "4 of 9 games" while it's still being played.
const gamesText = ({ games, left = 0 }: RecapNight) => {
	const n = games.length + left;
	return `${left > 0 ? `${games.length} of ` : ""}${n} ${n === 1 ? "game" : "games"}`;
};

// The night and every final of it. (The court's code fetched and readied
// while the cover is up, and the first game's play staged.)
const Cover = ({ night, feeds }: { night: RecapNight; feeds: Feeds }) => {
	useAhead(feeds, night.games[0]);
	useEffect(() => {
		let up = true;
		warmClipCourt(() => up).catch(() => {});
		return () => {
			up = false;
		};
	}, []);
	const n = night.games.length;
	return (
		<>
			<Head kicker="Nightly Recap" title={night.when} />
			<div className="rs-sub">{gamesText(night)}</div>
			<div className={clsx("rs-finals", { "rs-finals-many": n > 7 })}>
				{night.games.map((game) => (
					<FinalCard key={game.gid} game={game} row />
				))}
			</div>
			<div className="rs-hint">Tap to start</div>
		</>
	);
};

// A game still to come, on the same slim row: each side's record where its
// score would be, when it tips over the seam.
const ToComeRow = ({ game }: { game: UpcomingCardGame }) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const [home, away] = game.teams;
	const words = (t: typeof home, side: "away" | "home") => (
		<div
			className={clsx(
				"lh-gc-team",
				side === "home" ? "lh-gc-team-home" : "lh-gc-team-away",
			)}
		>
			<div className="lh-gc-scoreline rs-row-line">
				<div className="rs-row-abbrev">
					<RankTag rank={t.rank} seed={t.seed} />
					{teamOf(t.tid)?.abbrev}
				</div>
				<div className="rs-row-record">{recordOf(t)}</div>
			</div>
		</div>
	);
	const line = spreadLine(
		game.spread,
		teamOf(home.tid)?.abbrev ?? "",
		teamOf(away.tid)?.abbrev ?? "",
	);
	return (
		<div
			className="lh-gc-card rs-card-row"
			style={colorwayVars(colorsOf(away.tid), colorsOf(home.tid))}
		>
			<Side
				t={away}
				side="away"
				colors={colorsOf(away.tid)}
				logo={teamOf(away.tid)?.imgURL}
			/>
			{words(away, "away")}
			<div className="lh-gc-mid">
				<div className="lh-gc-final">
					{game.tip !== undefined ? formatTip(game.tip) : (line ?? "at")}
				</div>
			</div>
			{words(home, "home")}
			<Side
				t={home}
				side="home"
				colors={colorsOf(home.tid)}
				logo={teamOf(home.tid)?.imgURL}
			/>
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
			body: <Cover night={night} feeds={feeds} />,
			actions: full,
		},
	];
	night.games.forEach((game, i) => {
		slides.push({
			key: `game${game.gid}`,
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
			game.teams.flatMap((t) => t.leaders.map((p) => ({ p, t }))),
		)
		.sort((a, b) => b.p.gs - a.p.gs)
		.slice(0, TOP_SHOWN);
	if (lines.length > 0) {
		slides.push({
			key: "top",
			actions: full,
			body: (
				<>
					<Head kicker={night.when} title="Top performers" />
					<div className="rs-leads">
						{lines.map(({ p, t }, i) => (
							<LeaderBar
								key={p.pid}
								p={p}
								t={t}
								season={season}
								place={i + 1}
							/>
						))}
					</div>
				</>
			),
		});
	}

	if (toCome.length > 0) {
		slides.push({
			key: "toCome",
			actions: full,
			body: (
				<>
					<Head kicker={night.when} title="Still to come" />
					<div
						className={clsx("rs-finals", {
							"rs-finals-many": toCome.length > 7,
						})}
					>
						{toCome.map((game) => (
							<ToComeRow key={game.gid} game={game} />
						))}
					</div>
				</>
			),
		});
	}

	slides.push({
		key: "end",
		actions: full,
		body: (
			<div className="sr-center">
				<Head kicker="Nightly Recap" title={night.when} />
				<button
					type="button"
					className="btn btn-light sr-done"
					onClick={onClose}
				>
					Done
				</button>
			</div>
		),
	});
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
// the story the default, the video a tap from it): the night on the story's
// dark - the stories' mark, panels stacked one behind another in its first
// games' winners' colors, the night, and its first finals as the story's
// cover has them. The whole of it opens the story.
const COVER_GAMES = 4;
export const StoryCover = ({
	night,
	button = false,
	onOpen,
}: {
	night: RecapNight;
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
			<div className="rs-cover-head">
				{stack}
				<div className="rs-cover-words">
					<div className="rs-kicker">Nightly Recap</div>
					<div className="rs-cover-when">{night.when}</div>
				</div>
				{go}
			</div>
			<div className="rs-cover-finals">
				{night.games.slice(0, COVER_GAMES).map((game) => (
					<FinalCard key={game.gid} game={game} row />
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
			title={night?.when ? `Nightly Recap · ${night.when}` : "Nightly Recap"}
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
