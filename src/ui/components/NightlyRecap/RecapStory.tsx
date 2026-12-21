import clsx from "clsx";
import {
	useEffect,
	useMemo,
	useState,
	type CSSProperties,
	type ReactNode,
} from "react";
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
import { StoryFace, StoryPlayer, type StorySlide } from "../StoryPlayer.tsx";
import type {
	RecapCardTeam,
	RecapLeader,
	RecapNight,
	RecapNightGame,
} from "../../../worker/util/nightlyRecap.ts";
import { clipOf, loadFeed, pickedOf, spanOf, type Feeds } from "./feeds.ts";

// THE NIGHTLY RECAP AS A STORY (StoryPlayer.tsx), tapped through: the night,
// then each game, the biggest first - its final, its headline in the night's
// written recap, its play of the game on the 3D court, each side's best line
// - then the night's top performers.

// The 3D court set up only once its slide has been up this long: not for
// each slide tapped straight past.
const SETTLE_MS = 450;
// How many of the night's best lines its last slide shows.
const TOP_SHOWN = 5;

const winnerOf = (game: RecapNightGame) => {
	const [home, away] = game.teams;
	return away.pts > home.pts ? away : home;
};

// The game's play of the game - the one a one-play recap shows - cut from
// its reel. (undefined: on its way. null: none to show.)
const usePlay = (feeds: Feeds, game: RecapNightGame) => {
	const [got, setGot] = useState<
		| {
				events: any[];
				initialBoxScore: any;
				start: number;
				end: number;
		  }
		| null
		| undefined
	>();
	useEffect(() => {
		let live = true;
		void loadFeed(feeds, game.gid).then((feed) => {
			if (!live) {
				return;
			}
			const picked = feed ? pickedOf(feed, "one", game.mvp) : [];
			if (!feed || picked.length === 0) {
				setGot(null);
				return;
			}
			const clip = clipOf(feed, picked);
			const [start, end] = spanOf(clip);
			setGot({
				events: clip.events,
				initialBoxScore: feed.initialBoxScore,
				start,
				end,
			});
		});
		return () => {
			live = false;
		};
	}, [feeds, game.gid, game.mvp]);
	return got;
};

// The next game's play fetched and staged while this slide is up.
const useAhead = (feeds: Feeds, next: RecapNightGame | undefined) => {
	const { gender } = useLocal(["gender"]);
	useEffect(() => {
		if (!next) {
			return;
		}
		let live = true;
		void loadFeed(feeds, next.gid).then((feed) => {
			if (!live || !feed) {
				return;
			}
			const picked = pickedOf(feed, "one", next.mvp);
			if (picked.length === 0) {
				return;
			}
			const clip = clipOf(feed, picked);
			const [from, to] = spanOf(clip);
			prestageClip(clip.events, feed.initialBoxScore, gender, {
				from,
				to: to - 1,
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
				<div className="lh-gc-final">
					{row
						? game.overtimes > 0
							? finalText(game.overtimes).slice(6)
							: "F"
						: finalText(game.overtimes)}
				</div>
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
	const winner = winnerOf(game);
	const loser = winner === home ? away : home;
	const best = [winner, loser].flatMap((t) =>
		t.leaders[0] ? [{ p: t.leaders[0], t }] : [],
	);
	return (
		<>
			<FinalCard game={game} />
			{game.headline ? <h2 className="rs-headline">{game.headline}</h2> : null}
			<Play key={game.gid} feeds={feeds} game={game} />
			{best.length > 0 ? (
				<div className="rs-leads">
					{best.map(({ p, t }) => (
						<LeaderBar key={p.pid} p={p} t={t} season={season} />
					))}
				</div>
			) : null}
		</>
	);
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
			<div className="rs-sub">
				{n} {n === 1 ? "game" : "games"}
			</div>
			<div className={clsx("rs-finals", { "rs-finals-many": n > 7 })}>
				{night.games.map((game) => (
					<FinalCard key={game.gid} game={game} row />
				))}
			</div>
			<div className="rs-hint">Tap to start</div>
		</>
	);
};

const buildSlides = (
	night: RecapNight,
	feeds: Feeds,
	season: number,
	onClose: () => void,
): StorySlide[] => {
	const slides: StorySlide[] = [
		{
			key: "cover",
			body: <Cover night={night} feeds={feeds} />,
		},
	];
	night.games.forEach((game, i) => {
		slides.push({
			key: `game${game.gid}`,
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

	slides.push({
		key: "end",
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

// THE WAY IN, a section of its own under the recap: the stories' mark -
// panels stacked one behind another, each a game's winner's color, the
// night's biggest in front with its logo - and how many games it has.
export const StoryEntry = ({
	night,
	onOpen,
}: {
	night: RecapNight;
	onOpen: () => void;
}) => {
	const n = night.games.length;
	const panels = night.games.slice(0, 3).map(winnerOf);
	return (
		<button
			type="button"
			className="rs-entry"
			title="Watch as a story"
			onClick={onOpen}
		>
			<span className="rs-stack" aria-hidden>
				{panels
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
			<span className="rs-entry-words">
				<span className="rs-entry-title">Story</span>
				<span className="rs-entry-sub">
					{n} {n === 1 ? "game" : "games"}
				</span>
			</span>
			<svg className="rs-entry-go" viewBox="0 0 16 16" aria-hidden>
				<path
					d="M6 3l5 5-5 5"
					fill="none"
					stroke="currentColor"
					strokeWidth="2"
					strokeLinecap="round"
					strokeLinejoin="round"
				/>
			</svg>
		</button>
	);
};

const RecapStory = ({
	season,
	day,
	college = false,
	onClose,
}: {
	season: number;
	day: number;
	college?: boolean;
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

	const slides = useMemo(
		() =>
			night && night.games.length > 0
				? buildSlides(night, feeds, season, onClose)
				: [],
		[night, feeds, season, onClose],
	);

	return (
		<StoryPlayer
			title={night?.when ? `Nightly Recap · ${night.when}` : "Nightly Recap"}
			slides={slides}
			loading={night === null}
			empty="No games to recap."
			className="rs-story"
			dark
			onClose={onClose}
		/>
	);
};

export default RecapStory;
