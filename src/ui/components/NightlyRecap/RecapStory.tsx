import { useEffect, useMemo, useState } from "react";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { toWorker } from "../../util/toWorker.ts";
import {
	PlayClip,
	prestageClip,
	warmClipCourt,
} from "../../views/LiveGame/gamecast/HighlightClip.tsx";
import { PictureSpace } from "../pictureControls.tsx";
import {
	StoryFace,
	StoryLogo,
	StoryPlayer,
	type StorySlide,
} from "../StoryPlayer.tsx";
import type {
	RecapCardTeam,
	RecapLeader,
	RecapNight,
	RecapNightGame,
} from "../../../worker/util/nightlyRecap.ts";
import { clipOf, loadFeed, pickedOf, spanOf, type Feeds } from "./feeds.ts";
import { finalLabel } from "./RecapCards.tsx";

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
		<div className="rs-play sr-own">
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

const statLine = (p: RecapLeader) => `${p.trb} REB · ${p.ast} AST`;

const LeaderRow = ({
	p,
	team,
	season,
	label,
}: {
	p: RecapLeader;
	team: Pick<RecapCardTeam, "abbrev">;
	season: number;
	label?: string;
}) => (
	<div className="sr-row">
		<StoryFace pid={p.pid} season={season} className="sr-face-row" />
		<div className="sr-row-main">
			{label ? <div className="sr-row-label">{label}</div> : null}
			<div className="sr-row-name">
				<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>{" "}
				<span>{team.abbrev}</span>
			</div>
			<div className="sr-row-label">{statLine(p)}</div>
		</div>
		<div className="sr-row-value">
			<b>{p.pts}</b>
			<span>PTS</span>
		</div>
	</div>
);

const ScoreRow = ({
	t,
	won,
	playoffs,
}: {
	t: RecapCardTeam;
	won: boolean;
	playoffs: boolean;
}) => (
	<div className={won ? "rs-team" : "rs-team rs-lost"}>
		<StoryLogo team={{ imgURL: t.imgURL }} className="rs-logo" />
		<div className="rs-name">
			<div className="rs-team-name">
				{t.rank !== undefined ? <span>{t.rank}</span> : null}
				{t.region} {t.name}
			</div>
			{t.after ? (
				<div className="rs-record">
					{playoffs ? `Series ${t.after}` : t.after}
				</div>
			) : null}
		</div>
		<b className="rs-pts">{t.pts}</b>
	</div>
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
		<div className="sr-top rs-game">
			<div className="sr-kicker">{finalLabel(game.overtimes)}</div>
			<div className="rs-score">
				{[away, home].map((t) => (
					<ScoreRow
						key={t.tid}
						t={t}
						won={t === winner}
						playoffs={game.playoffs}
					/>
				))}
			</div>
			{game.headline ? (
				<div className="rs-headline">{game.headline}</div>
			) : null}
			<Play key={game.gid} feeds={feeds} game={game} />
			<div className="rs-leaders">
				{best.map(({ p, t }) => (
					<LeaderRow key={p.pid} p={p} team={t} season={season} />
				))}
			</div>
		</div>
	);
};

// (The court's code fetched and readied while the cover is up, and the first
// game's play staged.)
const Cover = ({ night, feeds }: { night: RecapNight; feeds: Feeds }) => {
	useAhead(feeds, night.games[0]);
	useEffect(() => {
		let up = true;
		warmClipCourt(() => up).catch(() => {});
		return () => {
			up = false;
		};
	}, []);
	const comma = night.when.indexOf(", ");
	const n = night.games.length;
	return (
		<div className="sr-center">
			<div className="sr-kicker">Nightly recap</div>
			{comma < 0 ? (
				<div className="sr-title rs-when">{night.when}</div>
			) : (
				<>
					<div className="sr-line">{night.when.slice(0, comma)}</div>
					<div className="sr-title rs-when">{night.when.slice(comma + 2)}</div>
				</>
			)}
			<div className="rs-logos">
				{night.games.map((game) => {
					const t = winnerOf(game);
					return (
						<StoryLogo
							key={game.gid}
							team={{ imgURL: t.imgURL }}
							className="rs-logo"
						/>
					);
				})}
			</div>
			<div className="sr-line">
				{n} {n === 1 ? "game" : "games"}
			</div>
			<div className="sr-hint">Tap to start</div>
		</div>
	);
};

const buildSlides = (
	night: RecapNight,
	feeds: Feeds,
	season: number,
	onClose: () => void,
): StorySlide[] => {
	const lead = night.games[0] ? winnerOf(night.games[0]).colors : undefined;
	const slides: StorySlide[] = [
		{
			key: "cover",
			colors: lead,
			body: <Cover night={night} feeds={feeds} />,
		},
	];
	night.games.forEach((game, i) => {
		slides.push({
			key: `game${game.gid}`,
			colors: winnerOf(game).colors,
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
			colors: lines[0]!.t.colors,
			body: (
				<div className="sr-top">
					<div className="sr-kicker">Top performers</div>
					<div className="sr-rows">
						{lines.map(({ p, t }) => (
							<LeaderRow key={p.pid} p={p} team={t} season={season} />
						))}
					</div>
				</div>
			),
		});
	}

	slides.push({
		key: "end",
		colors: lead,
		body: (
			<div className="sr-center">
				<div className="sr-kicker">That was</div>
				<div className="sr-title rs-when">{night.when}</div>
				<button type="button" className="sr-end-btn" onClick={onClose}>
					Done
				</button>
			</div>
		),
	});
	return slides;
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
			slides={slides}
			loading={night === null}
			empty="No games to recap."
			onClose={onClose}
		/>
	);
};

export default RecapStory;
