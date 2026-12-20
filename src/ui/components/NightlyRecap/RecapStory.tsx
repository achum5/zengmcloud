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

// Men's lines: face, name and team, points, rebounds, assists.
const LeaderTable = ({
	rows,
	season,
}: {
	rows: { p: RecapLeader; t: RecapCardTeam }[];
	season: number;
}) => (
	<table className="table table-sm sr-table">
		<thead>
			<tr>
				<th />
				<th>Player</th>
				<th className="sr-num">PTS</th>
				<th className="sr-num">REB</th>
				<th className="sr-num">AST</th>
			</tr>
		</thead>
		<tbody>
			{rows.map(({ p, t }) => (
				<tr key={p.pid}>
					<td className="sr-pic-cell">
						<StoryFace
							pid={p.pid}
							season={season}
							team={{ imgURL: t.imgURL, colors: t.colors }}
						/>
					</td>
					<td>
						<div className="sr-who">
							<div>
								<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
							</div>
							<div className="sr-who-sub">{t.abbrev}</div>
						</div>
					</td>
					<td className="sr-num">{p.pts}</td>
					<td className="sr-num">{p.trb}</td>
					<td className="sr-num">{p.ast}</td>
				</tr>
			))}
		</tbody>
	</table>
);

// The final, as a box score's line has it: each side's logo, name and
// record, and its points, the winner's bold.
const ScoreTable = ({ game }: { game: RecapNightGame }) => {
	const [home, away] = game.teams;
	const winner = winnerOf(game);
	return (
		<table className="table table-sm sr-table">
			<thead>
				<tr>
					<th>{finalText(game.overtimes)}</th>
					<th className="sr-num">F</th>
				</tr>
			</thead>
			<tbody>
				{[away, home].map((t) => (
					<tr key={t.tid}>
						<td>
							<div className="sr-team">
								<StoryLogo team={{ imgURL: t.imgURL }} className="sr-logo" />
								<div className="sr-who">
									<div className={t === winner ? "fw-bold" : undefined}>
										{t.rank !== undefined ? `${t.rank} ` : ""}
										{t.region} {t.name}
									</div>
									{t.after ? (
										<div className="sr-who-sub">
											{game.playoffs ? `Series ${t.after}` : t.after}
										</div>
									) : null}
								</div>
							</div>
						</td>
						<td className={t === winner ? "sr-num fw-bold" : "sr-num sr-muted"}>
							{t.pts}
						</td>
					</tr>
				))}
			</tbody>
		</table>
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
	const [home, away] = game.teams;
	const winner = winnerOf(game);
	const loser = winner === home ? away : home;
	const best = [winner, loser].flatMap((t) =>
		t.leaders[0] ? [{ p: t.leaders[0], t }] : [],
	);
	return (
		<>
			{game.headline ? <h2 className="sr-h">{game.headline}</h2> : null}
			<ScoreTable game={game} />
			<Play key={game.gid} feeds={feeds} game={game} />
			{best.length > 0 ? <LeaderTable rows={best} season={season} /> : null}
		</>
	);
};

// A side of a final on the cover: logo, abbreviation, points.
const Side = ({ t, won }: { t: RecapCardTeam; won: boolean }) => (
	<>
		<td>
			<div className="sr-team">
				<StoryLogo team={{ imgURL: t.imgURL }} className="sr-logo" />
				<span className={won ? "fw-bold" : undefined}>{t.abbrev}</span>
			</div>
		</td>
		<td className={won ? "sr-num fw-bold" : "sr-num sr-muted"}>{t.pts}</td>
	</>
);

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
			<h2 className="sr-h">{night.when}</h2>
			<p className="sr-sub">
				{n} {n === 1 ? "game" : "games"}
			</p>
			<table className="table table-sm sr-table">
				<tbody>
					{night.games.map((game) => {
						const [home, away] = game.teams;
						const winner = winnerOf(game);
						return (
							<tr key={game.gid}>
								<Side t={away} won={away === winner} />
								<td className="sr-muted text-center">@</td>
								<Side t={home} won={home === winner} />
								<td className="sr-num sr-muted">
									{game.overtimes > 0 ? finalText(game.overtimes).slice(6) : ""}
								</td>
							</tr>
						);
					})}
				</tbody>
			</table>
			<div className="sr-hint">Tap to start</div>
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
					<h2 className="sr-h">Top performers</h2>
					<LeaderTable rows={lines} season={season} />
				</>
			),
		});
	}

	slides.push({
		key: "end",
		body: (
			<div className="sr-center">
				<div className="sr-cover-sub mt-0">That was</div>
				<h2 className="sr-cover-title">{night.when}</h2>
				<button
					type="button"
					className="btn btn-primary sr-done"
					onClick={onClose}
				>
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
			title={night?.when ? `Nightly Recap · ${night.when}` : "Nightly Recap"}
			slides={slides}
			loading={night === null}
			empty="No games to recap."
			onClose={onClose}
		/>
	);
};

export default RecapStory;
