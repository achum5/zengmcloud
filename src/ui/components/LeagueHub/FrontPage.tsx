import { photoOf } from "../../../common/playerPhoto.ts";
import clsx from "clsx";
import {
	useEffect,
	useMemo,
	useState,
	useSyncExternalStore,
	type CSSProperties,
	type ReactNode,
} from "react";
import type {
	HubFront,
	HubLine,
	HubPlay,
	HubStory,
} from "../../../worker/views/dailyScheduleHub.ts";
import { subReel } from "../../../common/recapReel.ts";
import { toWorker } from "../../util/toWorker.ts";
import { PlayClip } from "../../views/LiveGame/gamecast/HighlightClip.tsx";
import { spanOf } from "../NightlyRecap/feeds.ts";
import { Modal } from "../Modal.tsx";
import { PictureSpace } from "../pictureControls.tsx";
import { PlaceSpark } from "./HubCharts.tsx";
import { typeInfoOf } from "../../../common/transactionInfo.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { usePlayerFace } from "../../util/playerFaces.ts";
import { PlayerPicture } from "../PlayerPicture.tsx";
import { SafeHtml } from "../SafeHtml.tsx";
import { bannerColors, useAllTeamColors } from "../TeamBanner.tsx";
import { RailCard } from "./HubRail.tsx";
import { Logo, RankTag } from "./GameCard.tsx";
import { NationalTag } from "../NationalTag.tsx";
import { formatTip } from "../../../common/tipTimes.ts";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import { useHubTeam } from "./hubTeams.ts";

// THE NIGHT AS A FRONT PAGE, the whole league's (Alex): under the night's
// recap video, its top stories (each its game's score, headline and man),
// the season's races with how they moved, and the league's moves off the
// floor. Every story is the night recap's own.

export const teamVars = (colors: string[] | undefined) => {
	const { bg, fg, accent } = bannerColors(colors);
	return {
		"--fp-bg": bg,
		"--fp-fg": fg,
		"--fp-accent": accent,
	} as CSSProperties;
};

// A team's colors, as the game cards have them.
export const useColorsOf = () => {
	const all = useAllTeamColors();
	const teamOf = useHubTeam();
	return (tid: number) => all?.[tid] ?? teamOf(tid)?.colors;
};

const boxUrl = (
	abbrev: string | undefined,
	tid: number,
	season: number,
	gid: number,
) => helpers.leagueUrl(["game_log", `${abbrev ?? tid}_${tid}`, season, gid]);

export const Picture = ({
	pid,
	season,
	tid,
}: {
	pid: number;
	season: number;
	tid?: number;
}) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, season, lid);
	// (Never the blank silhouette in a picture this size: his drawn face, which
	// every player has, when there's no photo.)
	const imgURL = face?.face ? photoOf(face.imgURL) : face?.imgURL;
	return face && (face.face || imgURL) ? (
		<PlayerPicture
			face={face.face}
			imgURL={imgURL}
			colors={face.colors}
			jersey={face.jersey}
			tid={tid ?? face.tid}
		/>
	) : null;
};

export const lastName = (name: string) => {
	const space = name.indexOf(" ");
	return space > 0 ? name.slice(space + 1) : name;
};

// The numbers a line is remembered for: points, then what else stood out.
export const bigNumbers = (p: HubLine): [string, string][] => {
	const out: [string, string][] = [[String(p.pts), "PTS"]];
	const extra: [number, string, number][] = [
		[p.reb, "REB", 8],
		[p.ast, "AST", 7],
		[p.stl, "STL", 4],
		[p.blk, "BLK", 4],
	];
	for (const [n, label, min] of extra) {
		if (n >= min) {
			out.push([String(n), label]);
		}
	}
	if (out.length < 3) {
		out.push([`${p.fg}-${p.fga}`, "FG"]);
	}
	if (out.length < 4 && p.tp >= 4) {
		out.push([`${p.tp}-${p.tpa}`, "3PT"]);
	}
	return out.slice(0, 4);
};

// A PLAY ON THE 3D COURT, one at a time, over the page: the recap's quick
// clip of it (its own possession, staged in a second or so - see the
// Nightly Recap), the score bug as it stood.
let shownPlay: HubPlay | undefined;
const playSubs = new Set<() => void>();
export const showPlay = (play: HubPlay | undefined) => {
	shownPlay = play;
	for (const f of playSubs) {
		f();
	}
};
const useShownPlay = () =>
	useSyncExternalStore(
		(f) => {
			playSubs.add(f);
			return () => {
				playSubs.delete(f);
			};
		},
		() => shownPlay,
	);

export const playTitle = (p: HubPlay) =>
	`${lastName(p.name)} ${p.andOne ? "and-one " : ""}${p.word}${
		p.winner === "won" ? " wins it" : p.winner === "tied" ? " forces OT" : ""
	}`;

const clockText = (s: number) => {
	const m = Math.floor(s / 60);
	const sec = Math.floor(s - m * 60);
	return `${m}:${String(sec).padStart(2, "0")}`;
};

const periodText = (p: HubPlay) =>
	p.period <= p.numPeriods
		? helpers.ordinal(p.period)
		: p.period - p.numPeriods === 1
			? "OT"
			: `${p.period - p.numPeriods}OT`;

export const PlayCourt = ({ play }: { play: HubPlay }) => {
	// undefined: on its way. null: none to play.
	const [feed, setFeed] = useState<any>();
	useEffect(() => {
		let live = true;
		toWorker("main", "getRecapFeed", { gid: play.gid, whole: false })
			.then((got: any) => {
				if (live) {
					setFeed(got && got.plays?.length > 0 ? got : null);
				}
			})
			.catch(() => {
				if (live) {
					setFeed(null);
				}
			});
		return () => {
			live = false;
		};
	}, [play.gid]);
	const clip = useMemo(
		() =>
			feed
				? subReel(
						{ events: feed.events, plays: feed.plays },
						(p) => p.i === play.i,
					)
				: undefined,
		[feed, play.i],
	);
	const [start, end] = useMemo(() => spanOf(clip), [clip]);
	const [failed, setFailed] = useState(false);
	// (Held till the court has the play to show, as the recap holds its card:
	// the play never runs under a picture still dark.)
	const [showable, setShowable] = useState(false);
	if (!clip || failed || clip.plays.length === 0) {
		return <PictureSpace flush />;
	}
	return (
		<PlayClip
			events={clip.events}
			start={start}
			end={end}
			initialBoxScore={feed.initialBoxScore}
			held={!showable}
			flush
			onShowable={() => setShowable(true)}
			onFail={() => setFailed(true)}
		/>
	);
};

// (Once on the page: the play picked anywhere on it.)
export const PlayHost = () => {
	const play = useShownPlay();
	const teamOf = useHubTeam();
	if (!play) {
		return null;
	}
	const t = teamOf(play.tid);
	return (
		<Modal centered show size="lg" onHide={() => showPlay(undefined)}>
			<Modal.Header closeButton>
				<Modal.Title className="fp-play-title">
					<Logo url={t?.imgURLSmall ?? t?.imgURL} size={24} />
					{playTitle(play)}
				</Modal.Title>
			</Modal.Header>
			<Modal.Body className="p-0">
				<PlayCourt play={play} />
			</Modal.Body>
		</Modal>
	);
};

// The team's logo, faint, behind a man's picture.
export const PicLogo = ({ url }: { url: string | undefined }) =>
	url ? (
		<span
			className="fp-pic-logo"
			style={{ backgroundImage: `url("${url}")` }}
			aria-hidden
		/>
	) : null;

// A play in a list of them: his whole face on his team's color, what it
// was and when, a tap from the 3D court.
export const PlayRow = ({
	play,
	season,
}: {
	play: HubPlay;
	season: number;
}) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const home = teamOf(play.home.tid);
	const away = teamOf(play.away.tid);
	return (
		<button
			type="button"
			className="gs-row gs-play"
			onClick={() => showPlay(play)}
			aria-label={`Play ${playTitle(play)}`}
		>
			<span
				className="fp-story-pic gs-pic"
				style={teamVars(colorsOf(play.tid))}
			>
				<PicLogo url={teamOf(play.tid)?.imgURL} />
				<Picture pid={play.pid} season={season} tid={play.tid} />
			</span>
			<span className="gs-row-text">
				<span className="gs-row-title">{playTitle(play)}</span>
				<span className="gs-row-sub">
					{periodText(play)} {clockText(play.clock)} · {home?.abbrev}{" "}
					{play.score[0]}, {away?.abbrev} {play.score[1]}
				</span>
			</span>
			<svg className="gs-play-mark" viewBox="0 0 24 24" aria-hidden>
				<path d="M8 5.5v13l11-6.5z" />
			</svg>
		</button>
	);
};

// A team in a story's score line: its logo, abbreviation and points (the
// winner's in full).
const ScoreSide = ({ t, won }: { t: HubStory["home"]; won: boolean }) => {
	const team = useHubTeam()(t.tid);
	return (
		<span className={clsx("fp-score-side", { "fp-score-won": won })}>
			<Logo url={team?.imgURLSmall ?? team?.imgURL} size={16} />
			<span>{team?.abbrev}</span>
			<b>{t.pts}</b>
		</span>
	);
};

// A story: its game's score (which game it is at a glance), the headline,
// its man's numbers, and his whole face on his team's color with its logo
// faint behind (the winner's logo where there's no man).
const StoryTile = ({ season, story }: { season: number; story: HubStory }) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const home = teamOf(story.home.tid);
	const p = story.man;
	const picTid = p ? p.tid : story.winnerTid;
	const picTeam = teamOf(picTid);
	const ot =
		story.overtimes === 0
			? ""
			: story.overtimes === 1
				? "OT"
				: `${story.overtimes}OT`;
	return (
		<div className="fp-story">
			<div className="fp-story-pic" style={teamVars(colorsOf(picTid))}>
				{p ? (
					<>
						<PicLogo url={picTeam?.imgURL} />
						<Picture pid={p.pid} season={season} tid={p.tid} />
					</>
				) : (
					<Logo url={picTeam?.imgURL} size={40} />
				)}
			</div>
			<div className="fp-story-text">
				<div className="fp-story-score">
					<ScoreSide t={story.away} won={story.winnerTid === story.away.tid} />
					<ScoreSide t={story.home} won={story.winnerTid === story.home.tid} />
					{ot ? <span className="fp-score-ot">{ot}</span> : null}
				</div>
				<a
					className="fp-story-head fp-stretch"
					href={boxUrl(home?.abbrev, story.home.tid, season, story.gid)}
				>
					{story.headline}
				</a>
				{p ? (
					<div className="fp-story-sub">
						{lastName(p.name)}{" "}
						{p.high ? (
							<>
								<b>{p.high.n}</b> {p.high.unit}, career high
							</>
						) : (
							bigNumbers(p)
								.slice(0, 3)
								.map(([n, label]) => `${n} ${label}`)
								.join(", ")
						)}
					</div>
				) : null}
			</div>
		</div>
	);
};

// A game still to come, told the same way: each side's record and when it
// tips, what there is to it (and what else), and the man it's about with his
// averages. A tap
// goes to its card among the night's games.
const PreviewTile = ({
	preview,
	season,
}: {
	preview: HubPreview;
	season: number;
}) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const { home, away, man: p, tip, national } = preview;
	const picTid = p?.tid ?? home.tid;
	const picTeam = teamOf(picTid);
	const side = (t: HubPreview["home"]) => {
		const team = teamOf(t.tid);
		return (
			<span className="fp-score-side">
				<Logo url={team?.imgURLSmall ?? team?.imgURL} size={16} />
				<span>
					<RankTag rank={t.rank} />
					{team?.abbrev}
				</span>
				<span>{t.record}</span>
			</span>
		);
	};
	return (
		<div className="fp-story">
			<div className="fp-story-pic" style={teamVars(colorsOf(picTid))}>
				{p ? (
					<>
						<PicLogo url={picTeam?.imgURL} />
						<Picture pid={p.pid} season={season} tid={p.tid} />
					</>
				) : (
					<Logo url={picTeam?.imgURL} size={40} />
				)}
			</div>
			<div className="fp-story-text">
				<div className="fp-story-score">
					{side(away)}
					{side(home)}
					{tip !== undefined ? (
						<span className="fp-story-tip">{formatTip(tip)}</span>
					) : null}
					{national ? <NationalTag tag={national} /> : null}
				</div>
				<button
					type="button"
					className="fp-story-head fp-stretch"
					onClick={() => {
						document
							.getElementById(gameCardId(preview.gid))
							?.scrollIntoView({ behavior: "smooth", block: "center" });
					}}
				>
					{preview.headline}
				</button>
				{preview.also ? (
					<div className="fp-story-more">
						{preview.also
							.slice(0, 2)
							.map((says) => `${says}.`)
							.join(" ")}
					</div>
				) : null}
				{p && p.pts > 0 ? (
					<div className="fp-story-sub">
						{lastName(p.name)} {p.pts.toFixed(1)} PTS, {p.reb.toFixed(1)} REB,{" "}
						{p.ast.toFixed(1)} AST
					</div>
				) : null}
			</div>
		</div>
	);
};

// (Its card on the page: see PreviewTile.)
export const gameCardId = (gid: number) => `hub-game-${gid}`;

export const StoryTiles = ({
	season,
	stories,
}: {
	season: number;
	stories: HubStory[];
}) =>
	stories.length > 0 ? (
		<section className="fp-stories">
			{stories.map((s) => (
				<StoryTile key={s.gid} season={season} story={s} />
			))}
		</section>
	) : null;

// TONIGHT'S STORIES: the user's own game first if it's still to come, then
// the top stories of what's been played, then the best of what's left.
const TONIGHT_TILES = 6;
export const TonightTiles = ({
	previews,
	season,
	stories,
}: {
	previews: HubPreview[];
	season: number;
	stories: HubStory[];
}) => {
	const own = previews.filter((p) => p.own);
	const rest = previews.filter((p) => !p.own);
	// (Half for each, or what the other leaves.)
	const room = TONIGHT_TILES - own.length;
	const told = stories.slice(
		0,
		Math.max(Math.ceil(room / 2), room - rest.length),
	);
	const left = rest.slice(0, room - told.length);
	if (own.length + told.length + left.length === 0) {
		return null;
	}
	const tile = (p: HubPreview) => (
		<PreviewTile key={p.gid} preview={p} season={season} />
	);
	return (
		<section className="fp-stories fp-tonight">
			{own.map(tile)}
			{told.map((s) => (
				<StoryTile key={s.gid} season={season} story={s} />
			))}
			{left.map(tile)}
		</section>
	);
};

// The night's whole recap, the article, a tap away.
export const WholeNight = ({ children }: { children: ReactNode }) => {
	const [open, setOpen] = useState(false);
	return (
		<div className="fp-full">
			<button
				type="button"
				className="btn btn-link fp-full-toggle"
				aria-expanded={open}
				onClick={() => setOpen(!open)}
			>
				{open ? "Hide the whole night" : "Read the whole night"}
			</button>
			{open ? children : null}
		</div>
	);
};

export const Move = ({ move }: { move: number | undefined }) =>
	move === undefined || move === 0 ? null : move === 99 ? (
		<span className="fp-move fp-new">New</span>
	) : (
		<span className={clsx("fp-move", move > 0 ? "fp-up" : "fp-down")}>
			{move > 0 ? "▲" : "▼"}
			{Math.abs(move)}
		</span>
	);

export const Ladders = ({
	ladders,
	season,
}: {
	ladders: HubFront["ladders"];
	season: number;
}) => {
	const [key, setKey] = useState(ladders[0]?.key);
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const ladder = ladders.find((l) => l.key === key) ?? ladders[0];
	if (!ladder) {
		return null;
	}
	const short: Record<string, string> = {
		mvp: "MVP",
		roy: "Rookie",
		dpoy: "Defense",
	};
	return (
		<RailCard
			title="Award races"
			more={{
				href: helpers.leagueUrl(["award_races", season]),
				text: "All races",
			}}
		>
			<div className="lh-tabs" role="tablist">
				{ladders.map((l) => (
					<button
						key={l.key}
						type="button"
						role="tab"
						aria-selected={l.key === ladder.key}
						className={clsx("lh-tab", { active: l.key === ladder.key })}
						onClick={() => setKey(l.key)}
					>
						{short[l.key] ?? l.name}
					</button>
				))}
			</div>
			<table className="fp-ladder">
				<thead>
					<tr>
						<th colSpan={3} />
						<th>PTS</th>
						<th>REB</th>
						<th>AST</th>
					</tr>
				</thead>
				<tbody>
					{ladder.rows.map((r, i) => {
						const t = teamOf(r.tid);
						return (
							<tr key={r.pid}>
								<td className="fp-ladder-rank">{i + 1}</td>
								<td className="fp-move-cell">
									<Move move={r.move} />
								</td>
								<td className="fp-ladder-who">
									<div>
										<span className="lh-face">
											<Picture pid={r.pid} season={season} />
										</span>
										<span className="fp-ladder-name">
											<a href={helpers.leagueUrl(["player", r.pid])}>
												{r.name}
											</a>
											<span className="fp-ladder-team">
												<Logo url={t?.imgURLSmall ?? t?.imgURL} size={14} />
												{t?.abbrev}
												{ladder.history ? (
													<PlaceSpark
														ranks={ladder.history.ranks[r.pid] ?? []}
														n={ladder.rows.length}
														color={bannerColors(colorsOf(r.tid)).bg}
													/>
												) : null}
											</span>
										</span>
									</div>
								</td>
								<td>{r.pts.toFixed(1)}</td>
								<td>{r.trb.toFixed(1)}</td>
								<td>{r.ast.toFixed(1)}</td>
							</tr>
						);
					})}
				</tbody>
			</table>
		</RailCard>
	);
};

export const Wire = ({ wire }: { wire: HubFront["wire"] }) => {
	const teamOf = useHubTeam();
	if (wire.length === 0) {
		return null;
	}
	return (
		<RailCard
			title="Around the league"
			more={{
				href: helpers.leagueUrl(["transactions", "all"]),
				text: "Transactions",
			}}
		>
			<ul className="lh-list fp-wire">
				{wire.map((e) => {
					const info = typeInfoOf({ type: e.type as any, tids: e.tids });
					return (
						<li key={e.eid} className="fp-wire-item">
							<span className="fp-wire-logos">
								{e.tids.slice(0, 2).map((tid) => (
									<Logo
										key={tid}
										url={teamOf(tid)?.imgURLSmall ?? teamOf(tid)?.imgURL}
										size={18}
									/>
								))}
							</span>
							<span className="fp-wire-text">
								{info ? (
									<span className="fp-wire-kind">{info.text}</span>
								) : null}
								<SafeHtml dirty={e.text} />
							</span>
						</li>
					);
				})}
			</ul>
		</RailCard>
	);
};
