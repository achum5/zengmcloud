import clsx from "clsx";
import {
	Suspense,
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
	HubYour,
} from "../../../worker/views/dailyScheduleHub.ts";
import { subReel, type RecapPlayKind } from "../../../common/recapReel.ts";
import { toWorker } from "../../util/toWorker.ts";
import { ClipCourt } from "../../views/LiveGame/gamecast/HighlightClip.tsx";
import { spanOf } from "../NightlyRecap/index.tsx";
import { Modal } from "../Modal.tsx";
import { PlaceSpark, ShotChart } from "./HubCharts.tsx";
import { isSchoolTid } from "../../../common/college.ts";
import type { RecapDayStandings } from "../../../worker/util/getDayGamesForRecap.ts";
import { typeInfoOf } from "../../../common/transactionInfo.ts";
import { formatGameDate } from "../../../common/calendarDates.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { usePlayerFace } from "../../util/playerFaces.ts";
import { PlayerPicture } from "../PlayerPicture.tsx";
import { SafeHtml } from "../SafeHtml.tsx";
import { bannerColors, useAllTeamColors } from "../TeamBanner.tsx";
import { RailCard } from "./HubRail.tsx";
import { Logo } from "./GameCard.tsx";
import { useHubTeam } from "./hubTeams.ts";

// THE NIGHT AS A FRONT PAGE: the user's teams' nights, the lead
// story as a picture (the man, the numbers, the game's lead line), the next
// stories as tiles, the season's races with how they moved, and the league's
// moves off the floor. Every story is the night recap's own.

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
	const imgURL =
		face?.imgURL && face.face && face.imgURL.includes("blank-face")
			? undefined
			: face?.imgURL;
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

const finalText = (s: HubStory, abbrevOf: (tid: number) => string) => {
	const w = s.winnerTid === s.home.tid ? s.home : s.away;
	const l = s.winnerTid === s.home.tid ? s.away : s.home;
	const ot =
		s.overtimes === 0 ? "" : s.overtimes === 1 ? " OT" : ` ${s.overtimes}OT`;
	return `${abbrevOf(w.tid)} ${w.pts}, ${abbrevOf(l.tid)} ${l.pts}${ot}`;
};

// The lead through the game, home's side up: each side's color where it led.
const FlowChart = ({
	flow,
	homeColor,
	awayColor,
}: {
	flow: NonNullable<HubStory["flow"]>;
	homeColor: string;
	awayColor: string;
}) => {
	const W = 600;
	const H = 64;
	const max = Math.max(10, ...flow.margins.map((m) => Math.abs(m)));
	const n = flow.margins.length;
	const x = (i: number) => (i / Math.max(1, n - 1)) * W;
	const y = (m: number) => H / 2 - (m / max) * (H / 2 - 3);
	const line = flow.margins
		.map(
			(m, i) => `${i === 0 ? "M" : "L"}${x(i).toFixed(1)},${y(m).toFixed(1)}`,
		)
		.join("");
	const area = `${line}L${W},${H / 2}L0,${H / 2}Z`;
	const end = flow.periodEnds.at(-1) ?? 1;
	return (
		<svg
			className="fp-flow"
			viewBox={`0 0 ${W} ${H}`}
			preserveAspectRatio="none"
			aria-hidden
		>
			<defs>
				<clipPath id="fp-up">
					<rect x={0} y={0} width={W} height={H / 2} />
				</clipPath>
				<clipPath id="fp-down">
					<rect x={0} y={H / 2} width={W} height={H / 2} />
				</clipPath>
			</defs>
			{flow.periodEnds.slice(0, -1).map((t) => (
				<line
					key={t}
					className="fp-flow-period"
					x1={(t / end) * W}
					x2={(t / end) * W}
					y1={0}
					y2={H}
				/>
			))}
			<line className="fp-flow-zero" x1={0} x2={W} y1={H / 2} y2={H / 2} />
			<path d={area} fill={homeColor} clipPath="url(#fp-up)" opacity={0.9} />
			<path d={area} fill={awayColor} clipPath="url(#fp-down)" opacity={0.9} />
			<path className="fp-flow-line" d={line} fill="none" />
		</svg>
	);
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

const KIND_WORD: Record<RecapPlayKind, string> = {
	dunk: "dunk",
	rim: "layup",
	three: "three",
	block: "block",
	steal: "steal",
	basket: "jumper",
};

export const playTitle = (p: HubPlay) =>
	`${lastName(p.name)} ${p.andOne ? "and-one " : ""}${KIND_WORD[p.kind]}${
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

const PlayCourt = ({ play }: { play: HubPlay }) => {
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
	const [take, setTake] = useState(0);
	const [failed, setFailed] = useState(false);
	// (Held till the court has the play to show, as the recap holds its card:
	// the play never runs under a picture still dark.)
	const [showable, setShowable] = useState(false);
	const dark = <div className="fp-play-dark" />;
	if (!clip || failed || clip.plays.length === 0) {
		return dark;
	}
	return (
		<Suspense fallback={dark}>
			<ClipCourt
				key={take}
				events={clip.events}
				start={start}
				end={end}
				initialBoxScore={feed.initialBoxScore}
				paused={!showable}
				onShowable={() => setShowable(true)}
				onAgain={() => setTake((n) => n + 1)}
				onFail={() => setFailed(true)}
			/>
		</Suspense>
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

// The round button that plays it.
export const PlayMark = () => (
	<span className="fp-play-mark" aria-hidden>
		<svg viewBox="0 0 24 24">
			<path d="M8 5.5v13l11-6.5z" />
		</svg>
	</span>
);

// The team's logo, faint, behind a man's picture.
export const PicLogo = ({ url }: { url: string | undefined }) =>
	url ? (
		<span
			className="fp-pic-logo"
			style={{ backgroundImage: `url("${url}")` }}
			aria-hidden
		/>
	) : null;

export const Highlight = ({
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
			className="fp-hl"
			onClick={() => showPlay(play)}
			aria-label={`Play ${playTitle(play)}`}
		>
			<span className="fp-hl-pic" style={teamVars(colorsOf(play.tid))}>
				<PicLogo url={teamOf(play.tid)?.imgURL} />
				<span className="fp-hl-face">
					<Picture pid={play.pid} season={season} tid={play.tid} />
				</span>
				<PlayMark />
			</span>
			<span className="fp-hl-title">{playTitle(play)}</span>
			<span className="fp-hl-sub">
				{periodText(play)} {clockText(play.clock)}, {home?.abbrev}{" "}
				{play.score[0]}, {away?.abbrev} {play.score[1]}
			</span>
		</button>
	);
};

// THE NIGHT'S TOP PLAYS, each a tap from the 3D court.
export const PlaysOfTheNight = ({
	plays,
	season,
}: {
	plays: HubPlay[];
	season: number;
}) =>
	plays.length > 0 ? (
		<section className="fp-hls">
			<h2 className="lh-section-title">Plays of the night</h2>
			<div className="fp-hl-row">
				{plays.map((p) => (
					<Highlight key={`${p.gid}:${p.i}`} play={p} season={season} />
				))}
			</div>
		</section>
	) : null;

export const LeadStoryCard = ({
	season,
	story,
}: {
	season: number;
	story: HubStory;
}) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const winner = teamOf(story.winnerTid);
	const star = story.star;
	const starTid = star ? star.tid : story.winnerTid;
	const starTeam = star ? teamOf(star.tid) : winner;
	const home = teamOf(story.home.tid);
	const away = teamOf(story.away.tid);
	const abbrevOf = (tid: number) => teamOf(tid)?.abbrev ?? "";
	const play = story.play;
	return (
		<div className="fp-lead" style={teamVars(colorsOf(starTid))}>
			<a
				className="fp-cover"
				href={boxUrl(home?.abbrev, story.home.tid, season, story.gid)}
				aria-label={story.headline}
			/>
			<div className="fp-lead-band">
				<div className="fp-lead-text">
					<h2 className="fp-lead-head">{story.headline}</h2>
					{/\d+-\d+/.test(story.headline) ? null : (
						<div className="fp-lead-final">{finalText(story, abbrevOf)}</div>
					)}
					{star ? (
						<div className="fp-lead-line">
							<span className="fp-lead-name">{star.name}</span>
							<span className="fp-lead-nums">
								{bigNumbers(star).map(([n, label]) => (
									<span key={label} className="fp-num">
										<b>{n}</b>
										<span>{label}</span>
									</span>
								))}
							</span>
						</div>
					) : null}
					{play ? (
						<button
							type="button"
							className="fp-lead-play"
							onClick={() => showPlay(play)}
						>
							<PlayMark />
							<span>{playTitle(play)}</span>
						</button>
					) : null}
				</div>
				{starTeam?.imgURL ? (
					<img className="fp-lead-mark" src={starTeam.imgURL} alt="" />
				) : null}
				{star ? (
					<div className="fp-lead-photo">
						<Picture pid={star.pid} season={season} tid={star.tid} />
					</div>
				) : null}
			</div>
			{story.flow || (star && story.shots && story.shots.length > 0) ? (
				<div className="fp-lead-flow">
					{story.flow ? (
						<>
							<span className="fp-flow-teams">
								<Logo url={home?.imgURLSmall ?? home?.imgURL} size={16} />
								<Logo url={away?.imgURLSmall ?? away?.imgURL} size={16} />
							</span>
							<FlowChart
								flow={story.flow}
								homeColor={bannerColors(colorsOf(story.home.tid)).bg}
								awayColor={bannerColors(colorsOf(story.away.tid)).bg}
							/>
						</>
					) : null}
					{star && story.shots && story.shots.length > 0 ? (
						<span className="fp-shots-box">
							<span className="fp-shots-cap">
								{lastName(star.name)} {star.fg}-{star.fga}
							</span>
							<ShotChart
								shots={story.shots}
								color={bannerColors(colorsOf(star.tid)).bg}
								college={isSchoolTid(star.tid)}
							/>
						</span>
					) : null}
				</div>
			) : null}
		</div>
	);
};

// A story's picture: the man it's about, his whole face on his team's color
// (the loser's man when it's his night), or the winner's logo.
const tileMan = (s: HubStory): HubLine | undefined =>
	s.kind === "monsterLoss" && s.loserStar
		? s.loserStar
		: (s.star ?? s.loserStar);

const StoryTile = ({ season, story }: { season: number; story: HubStory }) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const home = teamOf(story.home.tid);
	const abbrevOf = (tid: number) => teamOf(tid)?.abbrev ?? "";
	const p = tileMan(story);
	const picTid = p ? p.tid : story.winnerTid;
	const picTeam = teamOf(picTid);
	const play = story.play;
	const pic = p ? (
		<Picture pid={p.pid} season={season} tid={p.tid} />
	) : (
		<Logo url={picTeam?.imgURL} size={40} />
	);
	return (
		<div className="fp-story">
			{play ? (
				<button
					type="button"
					className="fp-story-pic fp-story-playable"
					style={teamVars(colorsOf(picTid))}
					onClick={() => showPlay(play)}
					aria-label={`Play ${playTitle(play)}`}
				>
					{p ? <PicLogo url={picTeam?.imgURL} /> : null}
					{pic}
					<PlayMark />
				</button>
			) : (
				<div className="fp-story-pic" style={teamVars(colorsOf(picTid))}>
					{p ? <PicLogo url={picTeam?.imgURL} /> : null}
					{pic}
				</div>
			)}
			<div className="fp-story-text">
				<a
					className="fp-story-head fp-stretch"
					href={boxUrl(home?.abbrev, story.home.tid, season, story.gid)}
				>
					{story.headline}
				</a>
				<div className="fp-story-sub">
					{p ? (
						<span>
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
						</span>
					) : null}
					{/\d+-\d+/.test(story.headline) ? null : (
						<span>{finalText(story, abbrevOf)}</span>
					)}
				</div>
			</div>
		</div>
	);
};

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

// THE USER'S TEAMS ON THE NIGHT (in a shared league, every person's): each
// one's result and best man, a tap from its best play, where it stands and
// what's next.
export const YourNight = ({
	season,
	standings,
	yours,
}: {
	season: number;
	standings?: RecapDayStandings;
	yours: HubYour[];
}) => {
	const teamOf = useHubTeam();
	const colorsOf = useColorsOf();
	const abbrevOf = (tid: number) => teamOf(tid)?.abbrev ?? "";
	if (yours.length === 0) {
		return null;
	}
	return (
		<section
			className={clsx("fp-yours", { "fp-yours-one": yours.length === 1 })}
		>
			{yours.map(({ tid, game, man, play, next }) => {
				const t = teamOf(tid);
				let conf: string | undefined;
				let row:
					| RecapDayStandings["confs"][number]["teams"][number]
					| undefined;
				for (const c of standings?.confs ?? []) {
					const found = c.teams.find((x) => x.tid === tid);
					if (found) {
						conf = c.name
							.replace(/ern Conference$/, "")
							.replace(/ Conference$/, "");
						row = found;
					}
				}
				const move =
					row?.rankBefore !== undefined ? row.rankBefore - row.rank : 0;
				const won = game ? game.pts > game.oppPts : undefined;
				const ot = !game
					? ""
					: game.overtimes === 0
						? ""
						: game.overtimes === 1
							? " OT"
							: ` ${game.overtimes}OT`;
				const pic = man ? (
					<span className="fp-your-face">
						<Picture pid={man.pid} season={season} tid={tid} />
					</span>
				) : (
					<Logo url={t?.imgURL} size={44} />
				);
				return (
					<div key={tid} className="fp-your">
						{play ? (
							<button
								type="button"
								className="fp-your-pic fp-story-playable"
								style={teamVars(colorsOf(tid))}
								onClick={() => showPlay(play)}
								aria-label={`Play ${playTitle(play)}`}
							>
								{man ? <PicLogo url={t?.imgURL} /> : null}
								{pic}
								<PlayMark />
							</button>
						) : (
							<div className="fp-your-pic" style={teamVars(colorsOf(tid))}>
								{man ? <PicLogo url={t?.imgURL} /> : null}
								{pic}
							</div>
						)}
						<div className="fp-your-text">
							<a
								className="fp-your-line fp-your-top fp-stretch"
								href={
									game
										? boxUrl(t?.abbrev, tid, season, game.gid)
										: helpers.leagueUrl([
												"roster",
												`${t?.abbrev}_${tid}`,
												season,
											])
								}
							>
								<span className="fp-your-name">{t?.region}</span>
								{row ? (
									<span className="fp-your-rec">
										{row.won}-{row.lost}
									</span>
								) : null}
							</a>
							<div className="fp-your-line">
								<span className="fp-your-result">
									{game ? (
										<>
											<b className={won ? "fp-w" : "fp-l"}>{won ? "W" : "L"}</b>{" "}
											{game.pts}-{game.oppPts}
											{ot} {game.home ? "vs" : "at"} {abbrevOf(game.oppTid)}
										</>
									) : (
										"Off tonight"
									)}
								</span>
								{row ? (
									<span className="fp-your-place">
										{helpers.ordinal(row.rank)} {conf}
										{move !== 0 ? (
											<span className={move > 0 ? "fp-up" : "fp-down"}>
												{move > 0 ? " ▲" : " ▼"}
												{Math.abs(move)}
											</span>
										) : null}
									</span>
								) : null}
							</div>
							{man ? (
								<div className="fp-your-man">
									{lastName(man.name)}{" "}
									{man.high ? (
										<>
											<b>{man.high.n}</b> {man.high.unit}, career high
										</>
									) : (
										bigNumbers(man)
											.slice(0, 3)
											.map(([n, label]) => `${n} ${label}`)
											.join(", ")
									)}
								</div>
							) : null}
							{next ? (
								<div className="fp-your-next">
									Next:{" "}
									{next.date
										? formatGameDate(next.date, "short")
										: `Day ${next.day}`}{" "}
									{next.home ? "vs" : "at"} {abbrevOf(next.oppTid)}
								</div>
							) : null}
						</div>
					</div>
				);
			})}
		</section>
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
