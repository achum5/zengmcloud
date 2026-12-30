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
import Injuries from "../views/Player/Injuries.tsx";
import { SeasonLink } from "../views/Player/common.tsx";
import type { FooterRow } from "./DataTable/Footer.tsx";
import { DataTable, type DataTableRow } from "./DataTable/index.tsx";
import HideableSection from "./HideableSection.tsx";
import { HelpPopover } from "./HelpPopover.tsx";
import { spanOf } from "./NightlyRecap/feeds.ts";
import { PictureSpace } from "./pictureControls.tsx";
import { wrappedPlayerNameLabels } from "./PlayerNameLabels.tsx";
import { seasonWithIconsCol } from "./SeasonIcons.tsx";
import { wrappedTeamAbbrevLink } from "./TeamAbbrevLink.tsx";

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

// One table, his strengths first, then his weaknesses, then what's neither.
const Skills = ({
	report,
	clips,
	current,
	onPlay,
	onClose,
}: {
	report: Report;
	clips: Clip[];
	// (The one on the film.)
	current: ReportTrait | undefined;
	onPlay: (play: ReportPlay) => void;
	onClose: () => void;
}) => {
	const rows = [
		...report.strengths.map((trait) => ({ trait, type: "Strength" })),
		...report.weaknesses.map((trait) => ({ trait, type: "Weakness" })),
		...report.others.map((trait) => ({ trait, type: undefined })),
	];
	// (Neither, for a prospect from overseas.)
	const film = clips.length > 0;
	const stats = rows.some(({ trait }) => trait.stat !== undefined);
	const cols = getCols(
		[
			"Type",
			{ title: "Skill" },
			{
				title: "At His Size",
				desc: "Rank among the draft prospects closest to his height",
				sortSequence: ["asc", "desc"],
				sortType: "number",
			},
			...(film ? [{ title: "Film", noSearch: true, sortSequence: [] }] : []),
			{ title: "Ratings", sortSequence: [] },
			...(stats ? [{ title: "Stats", sortSequence: [] }] : []),
		],
		{ Type: { desc: undefined } },
	);
	return (
		<DataTable
			classNameWrapper="mb-3"
			cols={cols}
			controls="menu"
			defaultSort={[0, "asc"]}
			defaultStickyCols={2}
			name={`ProspectReport:Skills${film ? ":Film" : ""}${stats ? ":Stats" : ""}`}
			rows={rows.map(({ trait, type }, i) => ({
				key: trait.trait,
				data: [
					{
						value: type,
						searchValue: type,
						sortValue: i,
						classNames:
							type === "Strength"
								? "text-success"
								: type === "Weakness"
									? "text-danger"
									: undefined,
					},
					trait.label,
					{
						value: `${helpers.ordinal(trait.rank)} of ${trait.of}`,
						sortValue: trait.rank,
					},
					...(film
						? [
								{
									value:
										trait.plays.length > 0 ? (
											<button
												type="button"
												className={clsx(
													"btn btn-xs",
													current === trait
														? "btn-primary"
														: "btn-light-bordered",
												)}
												title="Play film"
												aria-label={`Play film: ${trait.label}`}
												onClick={() => onPlay(trait.plays[0]!)}
											>
												<span className="glyphicon glyphicon-play" />{" "}
												{trait.plays.length}
											</button>
										) : null,
									searchValue: undefined,
									sortValue: undefined,
								},
							]
						: []),
					trait.ratings
						.map(
							({ key, value }) =>
								`${getCols([`rating:${key}`])[0]!.title} ${value}`,
						)
						.join(", "),
					...(stats ? [trait.stat] : []),
				],
			}))}
			title={
				<>
					<h3 className="mb-0">Strengths and Weaknesses</h3>
					{film ? (
						<button
							type="button"
							className="btn btn-light-bordered btn-xs ms-2"
							onClick={() => {
								if (current) {
									onClose();
								} else {
									onPlay(clips[0]!.play);
								}
							}}
						>
							{current ? "Close film" : "Play film"}
						</button>
					) : null}
				</>
			}
		/>
	);
};

const outlookCols = getCols([
	{ title: "Level" },
	{
		title: "Rookie Year",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	},
	{
		title: "At His Best",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	},
]);

const Outlook = ({ report }: { report: Report }) =>
	report.outlook.length > 0 ? (
		<DataTable
			classNameWrapper="mb-3"
			cols={outlookCols}
			controls="menu"
			defaultSort={[0, "asc"]}
			name="ProspectReport:Outlook"
			rows={report.outlook.map((level, i) => ({
				key: level.label,
				data: [
					{ value: level.label, sortValue: i },
					{ value: `${draftPct(level.rookie)}%`, sortValue: level.rookie },
					{ value: `${draftPct(level.best)}%`, sortValue: level.best },
				],
			}))}
			title={
				<h3 className="mb-0">
					Could Become
					<HelpPopover title="Could Become" className="ms-1">
						<p>
							How often he gets this good when his career is played out from the
							ratings your scouts have.
						</p>
						{report.outlook.map((level) => (
							<div key={level.label}>
								{level.label}: {level.desc}
							</div>
						))}
					</HelpPopover>
				</h3>
			}
		/>
	) : null;

const COMP_STATS = ["pts", "trb", "ast"] as const;
const compCols = getCols([
	"Name",
	"Team",
	"Age",
	"Ovr",
	...COMP_STATS.map((stat) => `stat:${stat}`),
	"Drafted",
	"Pick",
]);

const Comps = ({ report }: { report: Report }) => {
	const { userTid } = useLocal(["userTid"]);
	if (report.comps.length === 0) {
		return null;
	}
	const rows: DataTableRow<"player">[] = report.comps.map((comp, i) => ({
		key: comp.pid,
		metadata: {
			type: "player",
			pid: comp.pid,
			season: report.season,
			playoffs: "regularSeason",
		},
		data: [
			{
				...wrappedPlayerNameLabels({
					pid: comp.pid,
					firstName: comp.firstName,
					firstNameShort: comp.firstNameShort,
					lastName: comp.lastName,
					skills: comp.skills,
					injury: comp.injury,
				}),
				// (The closest first.)
				sortValue: i,
			},
			wrappedTeamAbbrevLink({ tid: comp.tid, abbrev: comp.abbrev }),
			comp.age,
			comp.ovr,
			...COMP_STATS.map((stat) =>
				comp.stats ? helpers.roundStat(comp.stats[stat], stat) : null,
			),
			comp.draft?.year,
			comp.draft ? `${comp.draft.round}-${comp.draft.pick}` : null,
		],
		classNames: { "table-info": comp.tid === userTid },
	}));
	return (
		<DataTable
			classNameWrapper="mb-3"
			cols={compCols}
			controls="menu"
			defaultSort={[0, "asc"]}
			defaultStickyCols={1}
			name="ProspectReport:Comps"
			rows={rows}
			title={
				<h3
					className="mb-0"
					title="Pros his size with the same strengths, about as good as his pot"
				>
					Plays Like
				</h3>
			}
		/>
	);
};

const zoneCols = getCols([
	{ title: "Shot" },
	"M",
	"A",
	"%",
	{
		title: "Share",
		desc: "Share of his shots",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	},
	{
		title: "Class Avg",
		desc: "What the draft's other prospects shoot from there",
		sortSequence: ["desc", "asc"],
		sortType: "number",
	},
]);

const percent = (share: number | undefined) =>
	share === undefined ? null : helpers.roundStat(100 * share, "fgp");

const Zones = ({ report }: { report: Report }) =>
	report.zones.length > 0 ? (
		<DataTable
			classNameWrapper="mb-3"
			cols={zoneCols}
			controls="menu"
			defaultSort={[0, "asc"]}
			name="ProspectReport:Zones"
			rows={report.zones.map((zone, i) => ({
				key: zone.label,
				data: [
					{ value: zone.label, sortValue: i },
					zone.made,
					zone.att,
					percent(zone.att > 0 ? zone.made / zone.att : undefined),
					percent(zone.share),
					percent(zone.others),
				],
			}))}
			title={<h3 className="mb-0">{report.statsSeason} Shot Locations</h3>}
		/>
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
	STATS.map((stat) =>
		stats[stat] === undefined ? null : helpers.roundStat(stats[stat], stat),
	);

const factsOf = ({ classLabel, proj, recruit }: Report) =>
	[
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
	].filter((x) => x !== undefined);

// His college seasons as his page's stats tables have them, the latest on
// top, with what only a scout asks for where a career line would be.
const Seasons = ({ report }: { report: Report }) => {
	const { ranked, ranks, recent, seasons } = report;
	const facts = factsOf(report).join(" · ");
	if (seasons.length === 0) {
		return facts ? <p>{facts}</p> : null;
	}
	const ratings = seasons.some((row) => row.ovr !== undefined);
	const blank = ratings ? [null, null, null] : [null];
	const cols = getCols(
		[
			"Year",
			"Team",
			"Class",
			...(ratings ? ["Ovr", "Pot"] : []),
			...STATS.map((stat) => `stat:${stat}`),
		],
		{ Year: seasonWithIconsCol, Team: { title: "School" } },
	);
	const footer: FooterRow[] = [];
	if (recent) {
		footer.push({
			data: [
				{ value: `Last ${recent.gp} games`, colspan: 2 },
				null,
				...blank,
				...statCells(recent),
			],
		});
	}
	if (ranked) {
		footer.push({
			data: [
				{ value: "vs. Top 25", colspan: 2 },
				null,
				...blank,
				...statCells(ranked),
			],
		});
	}
	if (ranks) {
		footer.push({
			data: [
				{
					value: (
						<span title={`Among the draft's ${ranks.of} prospects`}>
							Rank in draft
						</span>
					),
					colspan: 2,
				},
				null,
				...blank,
				...STATS.map((stat) =>
					ranks.stats[stat] === undefined
						? null
						: helpers.ordinal(ranks.stats[stat]),
				),
			],
		});
	}
	return (
		<DataTable
			classNameWrapper="mb-3"
			cols={cols}
			controls="menu"
			defaultSort={[0, "desc"]}
			defaultStickyCols={2}
			footer={footer}
			name={`ProspectReport:Seasons${ratings ? "" : ":NoRatings"}`}
			rows={seasons.map((row, i) => ({
				key: `${row.season}-${row.tid}`,
				data: [
					{
						value: <SeasonLink college pid={report.pid} season={row.season} />,
						searchValue: row.season,
						sortValue: i,
					},
					wrappedTeamAbbrevLink({
						abbrev: row.abbrev,
						season: row.season,
						tid: row.tid,
					}),
					{ value: row.classLabel, sortValue: i },
					...(ratings ? [row.ovr, row.pot] : []),
					...statCells(row.stats),
				],
			}))}
			title={facts}
		/>
	);
};

const ProspectReportBody = ({
	noInjuries,
	report,
}: {
	noInjuries?: boolean;
	report: Report;
}) => {
	const { challengeNoRatings } = useLocal(["challengeNoRatings"]);
	const clips = useMemo(() => clipsOf(report), [report]);
	const [at, setAt] = useState<number>();
	const now = at === undefined ? undefined : clips[at];
	const film = useRef<HTMLDivElement | null>(null);
	const playing = now !== undefined;
	// (It's up the page from the button that plays it.)
	useEffect(() => {
		if (playing) {
			film.current?.scrollIntoView({ block: "nearest" });
		}
	}, [playing]);
	return (
		<>
			<Seasons report={report} />
			{playing ? (
				<div ref={film} className="pr-film mb-3">
					<Film pid={report.pid} clips={clips} at={at} setAt={setAt} />
				</div>
			) : null}
			<Skills
				report={report}
				clips={clips}
				current={now?.trait}
				onPlay={(play) => {
					setAt(clips.findIndex((x) => keyOf(x.play) === keyOf(play)));
					film.current?.scrollIntoView({ block: "nearest" });
				}}
				onClose={() => setAt(undefined)}
			/>
			<div className="row">
				<div className="col-md-6">
					<Outlook report={report} />
				</div>
				<div className="col-md-6">
					<Zones report={report} />
				</div>
				<div className="col-md-6">
					<Comps report={report} />
				</div>
				{report.injuries.length > 0 && !noInjuries ? (
					<div className="col-md-6">
						<Injuries
							injuries={report.injuries}
							showRatings={!challengeNoRatings}
							title={<h3 className="mb-0">Injuries</h3>}
						/>
					</div>
				) : null}
			</div>
		</>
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
	noInjuries,
	pid,
	mark,
}: {
	// (They're further down his page already.)
	noInjuries: boolean;
	pid: number;
	mark?: unknown;
}) => {
	const report = useProspectReport(pid, mark);
	return report ? (
		<HideableSection title="Scouting Report">
			<ProspectReportBody key={pid} noInjuries={noInjuries} report={report} />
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
