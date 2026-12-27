import clsx from "clsx";
import {
	Suspense,
	useCallback,
	useEffect,
	useMemo,
	useRef,
	useState,
} from "react";
import { formatGameDate } from "../../common/calendarDates.ts";
import { draftPct } from "../../common/college.ts";
import { getCols } from "../../common/getCols.ts";
import { subReel } from "../../common/recapReel.ts";
import type { ScoutTape } from "../../common/scoutTape.ts";
import type {
	ProspectReport as Report,
	ReportPlay,
	ReportStats,
	ReportTrait,
} from "../../worker/util/prospectReport.ts";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { toWorker } from "../util/toWorker.ts";
import { CourtControls } from "../views/LiveGame/CourtControls.tsx";
import { CourtFrame } from "../views/LiveGame/gamecast/CourtFrame.tsx";
import {
	ClipCourt,
	prestageClip,
} from "../views/LiveGame/gamecast/HighlightClip.tsx";
import { ResponsiveTableWrapper } from "./ResponsiveTableWrapper.tsx";
import HideableSection from "./HideableSection.tsx";
import { HelpPopover } from "./HelpPopover.tsx";
import { spanOf } from "./NightlyRecap/feeds.ts";
import { PictureSpace } from "./pictureControls.tsx";

// A DRAFT PROSPECT'S SCOUTING REPORT (worker/util/prospectReport.ts), on his
// page and under his row on Draft Scouting, in plain tables: his strengths and
// weaknesses, what he could become, who he plays like, his college numbers -
// and his own plays that show each strength and weakness, played in 3D one
// after another as a draft outlet's video of him is. No court is made, nor
// any room for one, till they're asked for.

type Clip = { play: ReportPlay; trait: ReportTrait; good: boolean };

// His plays in the order the film goes through them: strengths first.
const clipsOf = (report: Report): Clip[] =>
	(
		[
			[report.strengths, true],
			[report.weaknesses, false],
		] as const
	).flatMap(([traits, good]) =>
		traits.flatMap((trait) =>
			trait.plays.map((play) => ({ play, trait, good })),
		),
	);

const keyOf = (play: ReportPlay) => `${play.gid}|${play.i}`;

const versus = (play: ReportPlay) =>
	`${play.home ? "vs." : "at"} ${
		play.opp.rank === undefined ? "" : `#${play.opp.rank} `
	}${play.opp.abbrev}`;

const whenOf = (play: ReportPlay) =>
	play.date === undefined
		? `Day ${play.day}`
		: formatGameDate(play.date, "monthDay");

const clockOf = (play: ReportPlay) => {
	const m = Math.floor(play.clock / 60);
	const s = Math.floor(play.clock - m * 60);
	return `${
		play.period <= 2
			? `${helpers.ordinal(play.period)} half`
			: play.period === 3
				? "OT"
				: `${play.period - 2}OT`
	} ${m}:${String(s).padStart(2, "0")}`;
};

type Feed = ScoutTape & { initialBoxScore: any };
type Staged = {
	events: any[];
	start: number;
	end: number;
	initialBoxScore: any;
};

// A play cut out of its game's tape, fetched once.
const stagedOf = async (
	feeds: Map<string, Promise<Staged | null>>,
	pid: number,
	play: ReportPlay,
): Promise<Staged | null> => {
	const key = keyOf(play);
	let got = feeds.get(key);
	if (!got) {
		got = (async () => {
			try {
				const feed = (await toWorker("main", "getRecapFeed", {
					gid: play.gid,
					scout: true,
				})) as Feed | undefined;
				const cut =
					feed &&
					subReel(
						{ events: feed.events, plays: feed.plays },
						(p) => p.i === play.i && p.pid === pid,
					);
				if (!cut || cut.plays.length === 0) {
					return null;
				}
				const [start, end] = spanOf(cut);
				return {
					events: cut.events,
					start,
					end,
					initialBoxScore: feed.initialBoxScore,
				};
			} catch (error) {
				console.error(error);
				return null;
			}
		})();
		feeds.set(key, got);
	}
	return got;
};

// The next one is on this long after a play ends.
const NEXT_MS = 900;

const Film = ({
	pid,
	clips,
	at,
	setAt,
}: {
	pid: number;
	clips: Clip[];
	at: number | undefined;
	setAt: (at: number | undefined) => void;
}) => {
	const { gender } = useLocal(["gender"]);
	const [feeds] = useState(() => new Map<string, Promise<Staged | null>>());
	// (null: it can't be played.)
	const [staged, setStaged] = useState<{ key: string; clip: Staged | null }>();
	const [showable, setShowable] = useState<string>();
	const [done, setDone] = useState<string>();
	const [paused, setPaused] = useState(false);
	const [take, setTake] = useState(0);
	const clip = at === undefined ? undefined : clips[at];
	const next = at === undefined ? undefined : clips[at + 1];
	const key = clip ? keyOf(clip.play) : undefined;
	const now = `${key}|${take}`;

	useEffect(() => {
		if (!clip) {
			return;
		}
		let live = true;
		void stagedOf(feeds, pid, clip.play).then((got) => {
			if (live) {
				setStaged({ key: keyOf(clip.play), clip: got });
			}
		});
		return () => {
			live = false;
		};
	}, [clip, feeds, pid]);

	// The next one staged while this one is up.
	const up = showable === now;
	useEffect(() => {
		if (!next || !up) {
			return;
		}
		let live = true;
		void stagedOf(feeds, pid, next.play).then((got) => {
			if (live && got) {
				prestageClip(got.events, got.initialBoxScore, gender, {
					from: got.start,
					to: got.end - 1,
					rank: 1,
				}).catch(() => {});
			}
		});
		return () => {
			live = false;
		};
	}, [next, up, feeds, gender, pid]);

	const go = useCallback(
		(to: number) => {
			setPaused(false);
			setAt(to);
		},
		[setAt],
	);
	const over = done === now || (staged?.key === key && staged?.clip === null);
	useEffect(() => {
		if (!over || paused || at === undefined || at + 1 >= clips.length) {
			return;
		}
		const id = setTimeout(() => go(at + 1), NEXT_MS);
		return () => {
			clearTimeout(id);
		};
	}, [over, paused, at, clips.length, go]);

	if (!clip || at === undefined) {
		return null;
	}
	const ready = staged?.key === key ? staged?.clip : undefined;
	const last = at + 1 >= clips.length;
	const what = (
		<>
			{clip.good ? "Strength" : "Weakness"}: <b>{clip.trait.label}</b>
		</>
	);
	return (
		<>
			<CourtFrame
				fullSize
				paused={paused || (over && last)}
				court={
					ready && !(over && done !== now) ? (
						<Suspense fallback={<PictureSpace flush />}>
							<ClipCourt
								key={now}
								events={ready.events}
								start={ready.start}
								end={ready.end}
								initialBoxScore={ready.initialBoxScore}
								paused={paused || !up}
								flush
								onShowable={() => setShowable(now)}
								onDone={() => setDone(now)}
								onFail={() => {
									setStaged({ key: key!, clip: null });
								}}
							/>
						</Suspense>
					) : (
						<PictureSpace flush />
					)
				}
				controls={
					<CourtControls
						paused={paused}
						onPlay={() => setPaused(false)}
						onPause={() => setPaused(true)}
						again={over && last ? () => setTake((n) => n + 1) : undefined}
						back={{
							label: "Previous",
							onClick: () => go(at - 1),
							disabled: at === 0,
						}}
						next={{
							label: "Next",
							onClick: () => go(at + 1),
							disabled: last,
						}}
					/>
				}
				over={<div className="pr-over">{what}</div>}
			/>
			<div className="d-flex gap-2 mt-1">
				<div className="flex-grow-1">
					<div>{what}</div>
					<div className="small text-body-secondary">
						{clip.play.word} {versus(clip.play)}, {whenOf(clip.play)},{" "}
						{clockOf(clip.play)}
					</div>
				</div>
				<div className="small text-body-secondary text-nowrap">
					{at + 1} of {clips.length}
				</div>
			</div>
		</>
	);
};

const colOf = (key: string) => getCols([key])[0]!;

const tableClass = "table table-sm table-striped table-borderless mb-0";

const Traits = ({
	title,
	traits,
	film,
	help,
	current,
	onPlay,
}: {
	title: string;
	film: boolean;
	help: boolean;
	traits: ReportTrait[];
	current: ReportTrait | undefined;
	onPlay: (play: ReportPlay) => void;
}) => (
	<table className={clsx(tableClass, "pr-traits")}>
		<thead>
			<tr>
				<th>{title}</th>
				<th>
					At his size
					{help ? (
						<HelpPopover title="At his size" className="ms-1">
							Where he ranks among the draft prospects closest to his height.
						</HelpPopover>
					) : null}
				</th>
				<th>{film ? "Film" : null}</th>
			</tr>
		</thead>
		<tbody>
			{traits.map((trait) => (
				<tr key={trait.trait}>
					<td>
						{trait.label}
						<span className="pr-ratings">
							{trait.ratings.map(({ key, value }) => {
								const col = colOf(`rating:${key}`);
								return (
									<span key={key} title={col.desc}>
										{col.title} {value}
									</span>
								);
							})}
						</span>
						{trait.stat ? (
							<div className="small text-body-secondary">{trait.stat}</div>
						) : null}
					</td>
					<td>
						{helpers.ordinal(trait.rank)} of {trait.of}
					</td>
					<td>
						{trait.plays.length > 0 ? (
							<button
								type="button"
								className={clsx(
									"btn btn-xs",
									current === trait ? "btn-primary" : "btn-light-bordered",
								)}
								title="Play film"
								aria-label={`Play film: ${trait.label}`}
								onClick={() => onPlay(trait.plays[0]!)}
							>
								<span className="glyphicon glyphicon-play" />{" "}
								{trait.plays.length}
							</button>
						) : null}
					</td>
				</tr>
			))}
		</tbody>
	</table>
);

const Outlook = ({ report }: { report: Report }) =>
	report.outlook.length > 0 ? (
		<table className={tableClass}>
			<thead>
				<tr>
					<th>
						Could become
						<HelpPopover title="Could become" className="ms-1">
							<p>
								How often he gets this good when his career is played out from
								the ratings your scouts have.
							</p>
							{report.outlook.map((level) => (
								<div key={level.label}>
									{level.label}: {level.desc}
								</div>
							))}
						</HelpPopover>
					</th>
					<th>Rookie year</th>
					<th>At his best</th>
				</tr>
			</thead>
			<tbody>
				{report.outlook.map((level) => (
					<tr key={level.label}>
						<td>{level.label}</td>
						<td>{draftPct(level.rookie)}%</td>
						<td>{draftPct(level.best)}%</td>
					</tr>
				))}
			</tbody>
		</table>
	) : null;

const Comps = ({ report }: { report: Report }) =>
	report.comps.length > 0 ? (
		<table className={tableClass}>
			<thead>
				<tr>
					<th title="Pros his size with the same strengths, about as good as his pot">
						Plays like
					</th>
					<th>Age</th>
					<th>Ovr</th>
					<th>PTS</th>
					<th>TRB</th>
					<th>AST</th>
					<th className="d-none d-sm-table-cell">Drafted</th>
				</tr>
			</thead>
			<tbody>
				{report.comps.map((comp) => (
					<tr key={comp.pid}>
						<td>
							<a href={helpers.leagueUrl(["player", comp.pid])}>{comp.name}</a>{" "}
							{comp.abbrev}
						</td>
						<td>{comp.age}</td>
						<td>{comp.ovr}</td>
						{(["pts", "trb", "ast"] as const).map((stat) => (
							<td key={stat}>
								{comp.stats ? helpers.roundStat(comp.stats[stat], stat) : null}
							</td>
						))}
						<td className="d-none d-sm-table-cell">
							{comp.draft
								? `${comp.draft.year} (${comp.draft.round}-${comp.draft.pick})`
								: "Undrafted"}
						</td>
					</tr>
				))}
			</tbody>
		</table>
	) : null;

const percent = (x: number) => `${(100 * x).toFixed(1)}%`;

const Zones = ({ report }: { report: Report }) =>
	report.zones.length > 0 ? (
		<table className={tableClass}>
			<thead>
				<tr>
					<th>{report.statsSeason} shooting</th>
					<th>M-A</th>
					<th>Pct</th>
					<th title="Share of his shots">Share</th>
					<th title="What the draft's other prospects shoot from there">
						Class avg
					</th>
				</tr>
			</thead>
			<tbody>
				{report.zones.map((zone) => (
					<tr key={zone.label}>
						<td>{zone.label}</td>
						<td>
							{zone.made}-{zone.att}
						</td>
						<td>{zone.att > 0 ? percent(zone.made / zone.att) : null}</td>
						<td>{zone.share === undefined ? null : percent(zone.share)}</td>
						<td>{zone.others === undefined ? null : percent(zone.others)}</td>
					</tr>
				))}
			</tbody>
		</table>
	) : null;

const STATS = [
	"gp",
	"min",
	"pts",
	"trb",
	"ast",
	"stl",
	"blk",
	"tov",
	"fgp",
	"tpp",
	"ftp",
	"tsp",
	"per",
] as const satisfies (keyof ReportStats)[];

const statCells = (stats: ReportStats) =>
	STATS.map((stat) => (
		<td key={stat}>
			{stats[stat] === undefined ? null : helpers.roundStat(stats[stat], stat)}
		</td>
	));

const Seasons = ({ report }: { report: Report }) => {
	const { ranked, ranks, recent, seasons } = report;
	if (seasons.length === 0) {
		return null;
	}
	const ratings = seasons.some((row) => row.ovr !== undefined);
	const labelSpan = ratings ? 5 : 3;
	return (
		<ResponsiveTableWrapper className="pr-seasons">
			<table className={tableClass}>
				<thead>
					<tr>
						<th>Season</th>
						<th className="text-start">School</th>
						<th className="text-start">Class</th>
						{ratings ? (
							<>
								<th>Ovr</th>
								<th>Pot</th>
							</>
						) : null}
						{STATS.map((stat) => {
							const col = colOf(`stat:${stat}`);
							return (
								<th key={stat} title={col.desc}>
									{col.title}
								</th>
							);
						})}
					</tr>
				</thead>
				<tbody>
					{seasons.map((row) => (
						<tr key={`${row.season}-${row.tid}`}>
							<td>{row.season}</td>
							<td className="text-start">
								<a
									href={helpers.leagueUrl([
										"roster",
										`${row.abbrev}_${row.tid}`,
										row.season,
									])}
								>
									{row.abbrev}
								</a>
							</td>
							<td className="text-start">{row.classLabel}</td>
							{ratings ? (
								<>
									<td>{row.ovr}</td>
									<td>{row.pot}</td>
								</>
							) : null}
							{statCells(row.stats)}
						</tr>
					))}
					{recent ? (
						<tr>
							<td colSpan={labelSpan}>Last {recent.gp} games</td>
							{statCells(recent)}
						</tr>
					) : null}
					{ranked ? (
						<tr>
							<td colSpan={labelSpan}>vs. Top 25</td>
							{statCells(ranked)}
						</tr>
					) : null}
					{ranks ? (
						<tr>
							<td colSpan={labelSpan}>Rank among {ranks.of} prospects</td>
							{STATS.map((stat) => (
								<td key={stat}>
									{ranks.stats[stat] === undefined
										? null
										: helpers.ordinal(ranks.stats[stat])}
								</td>
							))}
						</tr>
					) : null}
				</tbody>
			</table>
		</ResponsiveTableWrapper>
	);
};

const factsOf = ({ classLabel, injuries, proj, recruit }: Report) => {
	const worst = [...injuries].sort((a, b) => b.games - a.games).slice(0, 2);
	return [
		proj
			? proj.pick > proj.lastPick
				? "Projected undrafted"
				: `Projected pick: ${proj.pick}`
			: undefined,
		classLabel ? `Class: ${classLabel}` : undefined,
		recruit
			? `Recruit: ${[
					recruit.stars === undefined
						? undefined
						: `${recruit.stars} ${helpers.plural("star", recruit.stars)}`,
					recruit.rank === undefined
						? undefined
						: `${helpers.ordinal(recruit.rank)} in the country`,
				]
					.filter((x) => x !== undefined)
					.join(", ")}`
			: undefined,
		injuries.length === 0
			? "No injuries"
			: `${injuries.length} ${helpers.plural("injury", injuries.length, "injuries")}: ${worst
					.map(
						(x) =>
							`${x.type} (${x.season}, ${x.games} ${helpers.plural("game", x.games)})`,
					)
					.join(", ")}`,
	].filter((x) => x !== undefined);
};

export const ProspectReportBody = ({ report }: { report: Report }) => {
	const clips = useMemo(() => clipsOf(report), [report]);
	const [at, setAt] = useState<number>();
	const now = at === undefined ? undefined : clips[at];
	const film = useRef<HTMLDivElement | null>(null);
	const playing = now !== undefined;
	// (On a phone, up the page from the button that plays it.)
	useEffect(() => {
		if (playing) {
			film.current?.scrollIntoView({ block: "nearest" });
		}
	}, [playing]);
	return (
		<div className="pr">
			<div className="pr-facts">
				<div>{factsOf(report).join(" · ")}</div>
				{clips.length > 0 ? (
					<button
						type="button"
						className="btn btn-light-bordered btn-xs"
						onClick={() => setAt(playing ? undefined : 0)}
					>
						{playing ? (
							"Close film"
						) : (
							<>
								<span className="glyphicon glyphicon-play" /> Play film
							</>
						)}
					</button>
				) : null}
			</div>
			<Seasons report={report} />
			{playing ? (
				<div ref={film} className="pr-film">
					<Film pid={report.pid} clips={clips} at={at} setAt={setAt} />
				</div>
			) : null}
			<div className="pr-reads">
				{(
					[
						["Strengths", report.strengths],
						["Weaknesses", report.weaknesses],
						["Other skills", report.others],
					] as const
				).map(([title, traits], i) =>
					traits.length === 0 ? null : (
						<Traits
							key={title}
							film={title !== "Other skills"}
							help={i === 0}
							title={title}
							traits={traits}
							current={now?.trait}
							onPlay={(play) => {
								setAt(clips.findIndex((x) => keyOf(x.play) === keyOf(play)));
								film.current?.scrollIntoView({ block: "nearest" });
							}}
						/>
					),
				)}
			</div>
			<div className="pr-side">
				<Outlook report={report} />
				<Comps report={report} />
				<Zones report={report} />
			</div>
		</div>
	);
};

// (undefined: on its way. null: he has none. `mark`: asked again when it
// changes, what's on the page staying till it's in.)
const useProspectReport = (pid: number, mark?: unknown) => {
	const [got, setGot] = useState<{ pid: number; report: Report | null }>();
	useEffect(() => {
		let live = true;
		(async () => {
			let report: Report | undefined;
			try {
				report = await toWorker("main", "getProspectReport", pid);
			} catch (error) {
				console.error(error);
			}
			if (live) {
				setGot({ pid, report: report ?? null });
			}
		})();
		return () => {
			live = false;
		};
	}, [pid, mark]);
	return got?.pid === pid ? got.report : undefined;
};

// On his own page.
export const ProspectReportSection = ({
	pid,
	mark,
}: {
	pid: number;
	mark?: unknown;
}) => {
	const report = useProspectReport(pid, mark);
	return report ? (
		<HideableSection title="Scouting Report">
			<ProspectReportBody key={pid} report={report} />
		</HideableSection>
	) : null;
};

// Opened under his row in a table.
export const ProspectReportRow = ({ pid }: { pid: number }) => {
	const report = useProspectReport(pid);
	return report === undefined ? (
		<div className="pr-wait" />
	) : report === null ? (
		<div className="p-2">No scouting report</div>
	) : (
		<ProspectReportBody report={report} />
	);
};
