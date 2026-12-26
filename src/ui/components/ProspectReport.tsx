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
import { sidOfTid } from "../../common/college.ts";
import { getCols } from "../../common/getCols.ts";
import { subReel } from "../../common/recapReel.ts";
import type { ScoutTape } from "../../common/scoutTape.ts";
import type {
	ProspectReport as Report,
	ReportPlay,
	ReportTrait,
} from "../../worker/util/prospectReport.ts";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { usePlayerFace } from "../util/playerFaces.ts";
import { toWorker } from "../util/toWorker.ts";
import { CourtControls } from "../views/LiveGame/CourtControls.tsx";
import { CourtFrame } from "../views/LiveGame/gamecast/CourtFrame.tsx";
import {
	ClipCourt,
	prestageClip,
} from "../views/LiveGame/gamecast/HighlightClip.tsx";
import HideableSection from "./HideableSection.tsx";
import { HelpPopover } from "./HelpPopover.tsx";
import { PicLogo, Picture, teamVars } from "./LeagueHub/FrontPage.tsx";
import { spanOf } from "./NightlyRecap/feeds.ts";
import { PictureSpace } from "./pictureControls.tsx";

// A DRAFT PROSPECT'S SCOUTING REPORT (worker/util/prospectReport.ts), on his
// page and under his row on Draft Scouting: his strengths, his weaknesses,
// and his own plays that show each, played in 3D one after another as a
// draft outlet's video of him is - or the one tapped. No court is made till
// one is.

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
	season,
	clips,
	at,
	setAt,
}: {
	pid: number;
	season: number;
	clips: Clip[];
	at: number | undefined;
	setAt: (at: number | undefined) => void;
}) => {
	const { gender, lid, schoolInfoCache } = useLocal([
		"gender",
		"lid",
		"schoolInfoCache",
	]);
	const face = usePlayerFace(pid, season, lid);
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
		const school =
			face?.tid === undefined
				? undefined
				: schoolInfoCache?.[sidOfTid(face.tid)];
		return (
			<PictureSpace flush>
				<button
					type="button"
					className="pr-poster"
					style={teamVars(face?.colors)}
					onClick={() => go(0)}
					aria-label="Play film"
				>
					<PicLogo url={school?.imgURL} />
					<span className="pr-poster-face">
						<Picture pid={pid} season={season} />
					</span>
					<svg className="pr-poster-play" viewBox="0 0 48 48" aria-hidden>
						<circle cx="24" cy="24" r="24" />
						<path d="M 19 15 L 34 24 L 19 33 Z" />
					</svg>
				</button>
			</PictureSpace>
		);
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

const ratingTitle = (key: string) => getCols([`rating:${key}`])[0]!;

const Traits = ({
	title,
	traits,
	good,
	current,
	onPlay,
}: {
	title: string;
	traits: ReportTrait[];
	good: boolean;
	current: string | undefined;
	onPlay: (play: ReportPlay) => void;
}) => (
	<section className={clsx("pr-traits", good ? "pr-good" : "pr-bad")}>
		<h3>
			{title}
			{good ? (
				<HelpPopover title="Percentile" className="ms-2">
					His ratings against those of the draft prospects closest to his
					height.
				</HelpPopover>
			) : null}
		</h3>
		{traits.map((trait) => (
			<div key={trait.trait} className="pr-trait">
				<div className="d-flex align-items-baseline gap-2">
					<b>{trait.label}</b>
					<span className="pr-ratings">
						{trait.ratings.map(({ key, value }) => {
							const col = ratingTitle(key);
							return (
								<span key={key} title={col.desc}>
									{col.title} <b>{value}</b>
								</span>
							);
						})}
					</span>
					<span className="ms-auto text-nowrap">
						{helpers.ordinal(trait.pctl)}
					</span>
				</div>
				<div className="pr-bar">
					<div style={{ width: `${trait.pctl}%` }} />
				</div>
				{trait.stat ? (
					<div className="small text-body-secondary">{trait.stat}</div>
				) : null}
				{trait.plays.length > 0 ? (
					<div className="pr-plays">
						{trait.plays.map((play) => (
							<button
								key={keyOf(play)}
								type="button"
								className={clsx("btn btn-link", {
									"fw-bold": current === keyOf(play),
								})}
								title={`${whenOf(play)}, ${clockOf(play)}`}
								onClick={() => onPlay(play)}
							>
								<span className="glyphicon glyphicon-play" /> {play.word}{" "}
								{versus(play)}
							</button>
						))}
					</div>
				) : null}
			</div>
		))}
	</section>
);

const percent = (x: number) => `${(100 * x).toFixed(1)}%`;

const Zones = ({ report }: { report: Report }) =>
	report.zones.length > 0 ? (
		<table className="table table-sm table-striped table-borderless pr-zones">
			<thead>
				<tr>
					<th>{report.statsSeason} shooting</th>
					<th>M-A</th>
					<th>Pct</th>
					<th title="Share of his shots">Share</th>
					<th title="Percentile among draft prospects">Pctl</th>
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
						<td>
							{zone.pctl === undefined ? null : helpers.ordinal(zone.pctl)}
						</td>
					</tr>
				))}
			</tbody>
		</table>
	) : null;

export const ProspectReportBody = ({ report }: { report: Report }) => {
	const clips = useMemo(() => clipsOf(report), [report]);
	const [at, setAt] = useState<number>();
	const now = at === undefined ? undefined : clips[at];
	const film = useRef<HTMLDivElement | null>(null);
	const { proj, comp, classLabel } = report;
	const facts = [
		proj
			? proj.pick > proj.lastPick
				? "Projected undrafted"
				: `Projected pick: ${proj.pick}`
			: undefined,
		classLabel ? `Class: ${classLabel}` : undefined,
	].filter((x) => x !== undefined);
	return (
		<div className="pr">
			<div ref={film} className="pr-film">
				{clips.length > 0 ? (
					<Film
						pid={report.pid}
						season={report.season}
						clips={clips}
						at={at}
						setAt={setAt}
					/>
				) : null}
				<div className="my-2">
					{facts.join(" · ")}
					{comp ? (
						<>
							{facts.length > 0 ? " · " : null}
							Pro comparison:{" "}
							<a href={helpers.leagueUrl(["player", comp.pid])}>
								{comp.name}
							</a>,{" "}
							{comp.abbrev}
						</>
					) : null}
				</div>
				<div className="d-none d-lg-block">
					<Zones report={report} />
				</div>
			</div>
			<div className="pr-reads">
				{(
					[
						["Strengths", report.strengths, true],
						["Weaknesses", report.weaknesses, false],
					] as const
				).map(([title, traits, good]) => (
					<Traits
						key={title}
						title={title}
						traits={traits}
						good={good}
						current={now ? keyOf(now.play) : undefined}
						onPlay={(play) => {
							setAt(clips.findIndex((x) => keyOf(x.play) === keyOf(play)));
							// (On a phone, up the page from its plays.)
							film.current?.scrollIntoView({ block: "nearest" });
						}}
					/>
				))}
				<div className="d-lg-none">
					<Zones report={report} />
				</div>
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
