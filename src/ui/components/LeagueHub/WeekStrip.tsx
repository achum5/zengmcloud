import clsx from "clsx";
import {
	useEffect,
	useLayoutEffect,
	useRef,
	useState,
	type ReactNode,
} from "react";
import {
	addDays,
	formatGameDate,
	weekdayOf,
} from "../../../common/calendarDates.ts";
import type {
	CalendarGame,
	CalendarKeyDate,
} from "../../../worker/views/calendar.ts";
import { useSimTimes } from "../../util/simTimes.ts";
import { MonthCalendar } from "../MonthCalendar.tsx";
import {
	proDayUrl,
	useHubContext,
	useHubTeam,
	useHubUserTid,
} from "./hubTeams.ts";

// THE NIGHTS ACROSS THE TOP, as NBA.com and ESPN have them: the night's date
// and a calendar to jump anywhere on the left (the page has no title bar:
// its season and conference pickers sit by the date), then a week of
// nights, the one shown filled in - swiped a week at a time, or paged with
// the arrows. Without the NBA calendar there are no dates, so it is a run
// of day numbers instead.

export type Night = {
	day: number;
	date: string | undefined;
	numGames: number;
	// Playoff games on the plan that may not be needed.
	maybe?: number;
	playoffs: boolean;
	deadline: boolean;
	// The user's team's game that night.
	mine?: { home: boolean; opp: number };
};

const WEEKDAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const SPAN = 7;

// A night's page (on the college Daily Schedule, a college night's).
const useDayUrl = () => useHubContext()?.dayUrl ?? proDayUrl;

// Under the date: how many games.
const Games = ({ night }: { night: Night | undefined }) => (
	<span className="lh-week-games">
		{night && night.numGames > 0 ? (
			<>
				{night.numGames}
				{night.maybe ? "*" : ""}
				<span className="lh-week-games-word">
					{night.numGames === 1 ? " game" : " games"}
				</span>
			</>
		) : null}
	</span>
);

// The nights the user's team plays: its little logo in the corner.
const Mine = ({ night }: { night: Night | undefined }) => {
	const teamOf = useHubTeam();
	const userTid = useHubUserTid();
	if (!night?.mine || userTid === undefined) {
		return null;
	}
	const info = teamOf(userTid);
	const logo = info?.imgURLSmall ?? info?.imgURL;
	return logo ? <img className="lh-week-logo" src={logo} alt="" /> : null;
};

const useNightTitle = () => {
	const teamOf = useHubTeam();
	return (night: Night) => {
		const games = `${night.numGames} ${night.numGames === 1 ? "game" : "games"}${
			night.maybe ? `, ${night.maybe} if necessary` : ""
		}`;
		if (!night.mine) {
			return games;
		}
		const opp = teamOf(night.mine.opp);
		return `${games}, yours ${night.mine.home ? "vs" : "@"} ${opp?.region ?? ""} ${opp?.name ?? ""}`;
	};
};

const Arrow = ({
	dir,
	disabled,
	onClick,
}: {
	dir: "prev" | "next";
	disabled?: boolean;
	onClick: () => void;
}) => (
	<button
		type="button"
		className="lh-week-arrow"
		disabled={disabled}
		onClick={onClick}
		aria-label={dir === "prev" ? "Earlier" : "Later"}
	>
		<svg viewBox="0 0 16 16" width="16" height="16" aria-hidden>
			<path
				d={dir === "prev" ? "M10 3 5 8l5 5" : "m6 3 5 5-5 5"}
				fill="none"
				stroke="currentColor"
				strokeWidth="2"
				strokeLinecap="round"
				strokeLinejoin="round"
			/>
		</svg>
	</button>
);

// Pages of seven nights side by side, a swipe (or an arrow) a page: which
// one is showing, and the way to another. `page`: the shown night's, gone
// back to whenever another night is shown.
const usePager = (count: number, page: number, day: number) => {
	const ref = useRef<HTMLDivElement>(null);
	const [shown, setShown] = useState(page);
	useLayoutEffect(() => {
		const track = ref.current;
		if (track) {
			track.scrollLeft = page * track.clientWidth;
		}
		setShown(page);
	}, [page, count, day]);
	// (Made wider or narrower: the same page still.)
	const shownRef = useRef(shown);
	shownRef.current = shown;
	useEffect(() => {
		const track = ref.current;
		if (!track) {
			return;
		}
		let width = track.clientWidth;
		const observer = new ResizeObserver(() => {
			if (track.clientWidth !== width) {
				width = track.clientWidth;
				track.scrollLeft = shownRef.current * width;
			}
		});
		observer.observe(track);
		return () => {
			observer.disconnect();
		};
	}, []);
	const onScroll = () => {
		const track = ref.current;
		if (track && track.clientWidth > 0) {
			setShown(Math.round(track.scrollLeft / track.clientWidth));
		}
	};
	const go = (by: number) => {
		const track = ref.current;
		if (track) {
			track.scrollBy({ left: by * track.clientWidth, behavior: "smooth" });
		}
	};
	return { go, onScroll, ref, shown };
};

const Track = ({
	children,
	count,
	pager,
}: {
	children: ReactNode;
	count: number;
	pager: ReturnType<typeof usePager>;
}) => (
	<div className="lh-week-days">
		<Arrow
			dir="prev"
			disabled={pager.shown <= 0}
			onClick={() => pager.go(-1)}
		/>
		<div className="lh-week-track" ref={pager.ref} onScroll={pager.onScroll}>
			{children}
		</div>
		<Arrow
			dir="next"
			disabled={pager.shown >= count - 1}
			onClick={() => pager.go(1)}
		/>
	</div>
);

// The month grid, under the calendar button.
const MonthDropdown = ({
	calendar,
	date,
	label,
	season,
}: {
	calendar: {
		games: CalendarGame[];
		keyDates: CalendarKeyDate[];
		nightDays?: Record<string, number>;
		today: string | undefined;
	};
	date: string | undefined;
	label: string;
	season: number;
}) => {
	const [open, setOpen] = useState(false);
	const ref = useRef<HTMLDivElement>(null);
	useEffect(() => {
		if (!open) {
			return;
		}
		const close = (event: MouseEvent) => {
			if (ref.current && !ref.current.contains(event.target as Node)) {
				setOpen(false);
			}
		};
		document.addEventListener("mousedown", close);
		return () => {
			document.removeEventListener("mousedown", close);
		};
	}, [open]);
	// (A night picked in it: closed again.)
	useEffect(() => {
		setOpen(false);
	}, [date]);

	return (
		<div className="lh-month-wrap" ref={ref}>
			<button
				type="button"
				className="lh-month-button"
				aria-expanded={open}
				title="Calendar"
				onClick={() => setOpen((x) => !x)}
			>
				<span className="lh-month-label">{label}</span>
				<svg
					className="lh-month-icon"
					viewBox="0 0 16 16"
					width="16"
					height="16"
					aria-hidden
				>
					<rect
						x="1.5"
						y="2.5"
						width="13"
						height="12"
						rx="1.5"
						fill="none"
						stroke="currentColor"
					/>
					<path d="M1.5 6h13" stroke="currentColor" />
					<path d="M5 1v3M11 1v3" stroke="currentColor" strokeLinecap="round" />
					<rect x="4" y="8" width="2" height="2" fill="currentColor" />
					<rect x="7" y="8" width="2" height="2" fill="currentColor" />
					<rect x="10" y="8" width="2" height="2" fill="currentColor" />
					<rect x="4" y="11" width="2" height="2" fill="currentColor" />
				</svg>
				<span className="lh-caret" />
			</button>
			{open ? (
				<div className="lh-month-pop">
					<MonthCalendar
						compact
						plain
						games={calendar.games}
						keyDates={calendar.keyDates}
						nightDays={calendar.nightDays}
						season={season}
						selected={date}
						tid="all"
						today={calendar.today}
					/>
				</div>
			) : null}
		</div>
	);
};

// Sunday to Saturday.
const weekOf = (d: string) => addDays(d, -weekdayOf(d));

const DatedStrip = ({
	calendar,
	date,
	day,
	nights,
	pickers,
	recap,
	season,
	todayDate,
}: {
	pickers?: ReactNode;
	recap?: ReactNode;
	// (None on the college Daily Schedule: the month without its grid.)
	calendar:
		| {
				games: CalendarGame[];
				keyDates: CalendarKeyDate[];
				nightDays?: Record<string, number>;
				today: string | undefined;
		  }
		| undefined;
	todayDate?: string;
	date: string;
	day: number;
	nights: Night[];
	season: number;
}) => {
	// Each date's night - the one with games, where a trade deadline shares
	// its date with them.
	const byDate = new Map<string, Night>();
	for (const night of nights) {
		if (night.date === undefined) {
			continue;
		}
		const have = byDate.get(night.date);
		if (!have || (have.numGames === 0 && night.numGames > 0)) {
			byDate.set(night.date, night);
		}
	}

	// Every week of the season, the shown night's to start.
	const dated = nights.flatMap((night) =>
		night.date === undefined ? [] : [night.date],
	);
	const first = weekOf(dated.reduce((a, b) => (b < a ? b : a), date));
	const last = weekOf(dated.reduce((a, b) => (b > a ? b : a), date));
	const weeks: string[] = [];
	for (let week = first; week <= last; week = addDays(week, SPAN)) {
		weeks.push(week);
	}
	const pager = usePager(weeks.length, weeks.indexOf(weekOf(date)), day);
	const nightTitle = useNightTitle();
	const dayUrl = useDayUrl();
	const simTimes = useSimTimes();

	// The night shown, its date in full: the button to the calendar.
	const label = formatGameDate(date, "shortWithYear");

	return (
		<div className="lh-week">
			<div className="lh-week-left">
				<div className="lh-week-head">
					{calendar ? (
						<MonthDropdown
							calendar={calendar}
							date={date}
							label={label}
							season={season}
						/>
					) : (
						<div className="lh-month-wrap">
							<span className="lh-month-button lh-month-static">
								<span className="lh-month-label">{label}</span>
							</span>
						</div>
					)}
					{pickers ? <div className="lh-week-pickers">{pickers}</div> : null}
				</div>
				{recap}
			</div>
			<Track count={weeks.length} pager={pager}>
				{weeks.map((week) => (
					<div key={week} className="lh-week-page">
						{Array.from({ length: SPAN }, (_, i) => {
							const d = addDays(week, i);
							const night = byDate.get(d);
							const selected = night?.day === day;
							const today = (calendar ? calendar.today : todayDate) === d;
							const inner = (
								<>
									<span className="lh-week-top">{WEEKDAYS[weekdayOf(d)]}</span>
									<span className="lh-week-num">{Number(d.slice(8, 10))}</span>
									<Games night={night} />
									<Mine night={night} />
								</>
							);
							// (A college night is simmed with the pros' night that date,
							// or is a sim of its own: either way that date's.)
							const simTime =
								night && night.numGames > 0 ? simTimes.date(d) : undefined;
							return night && night.numGames > 0 ? (
								<a
									key={d}
									className={clsx("lh-week-day", simTime && "sim-time-day", {
										selected,
										today,
									})}
									href={dayUrl(season, night.day)}
									title={nightTitle(night)}
									data-sim-time={simTime}
								>
									{inner}
								</a>
							) : (
								<span
									key={d}
									className={clsx("lh-week-day lh-week-off", { today })}
								>
									{inner}
								</span>
							);
						})}
					</div>
				))}
			</Track>
		</div>
	);
};

const DayNumberStrip = ({
	day,
	nights,
	pickers,
	recap,
	season,
	todayDay,
}: {
	pickers?: ReactNode;
	recap?: ReactNode;
	day: number;
	nights: Night[];
	season: number;
	todayDay: number | undefined;
}) => {
	const list = nights.filter((night) => night.numGames > 0);
	const index = Math.max(
		0,
		list.findIndex((night) => night.day === day),
	);
	// Seven nights a page, counted back from the last, where the season is
	// in the playoffs (the first page the short one).
	const short = list.length % SPAN;
	const pages: Night[][] = short > 0 ? [list.slice(0, short)] : [];
	for (let i = short; i < list.length; i += SPAN) {
		pages.push(list.slice(i, i + SPAN));
	}
	const pager = usePager(
		pages.length,
		index < short
			? 0
			: Math.floor((index - short) / SPAN) + (short > 0 ? 1 : 0),
		day,
	);
	const playoffs = (pages[pager.shown] ?? pages[0])?.[0]?.playoffs;
	const nightTitle = useNightTitle();
	const dayUrl = useDayUrl();
	const simTimes = useSimTimes();

	return (
		<div className="lh-week">
			<div className="lh-week-left">
				<div className="lh-week-head">
					<div className="lh-month-wrap">
						<span className="lh-month-button lh-month-static">
							<span className="lh-month-label">
								Day {day}
								{playoffs ? ", playoffs" : ""}
							</span>
						</span>
					</div>
					{pickers ? <div className="lh-week-pickers">{pickers}</div> : null}
				</div>
				{recap}
			</div>
			<Track count={pages.length} pager={pager}>
				{pages.map((page) => (
					<div key={page[0]!.day} className="lh-week-page">
						{Array.from({ length: SPAN - page.length }, (_, i) => (
							<span key={`pad${i}`} className="lh-week-day lh-week-pad" />
						))}
						{page.map((night) => {
							const simTime = simTimes.day(season, night.day);
							return (
								<a
									key={night.day}
									className={clsx("lh-week-day", simTime && "sim-time-day", {
										selected: night.day === day,
										today: night.day === todayDay,
									})}
									href={dayUrl(season, night.day)}
									title={nightTitle(night)}
									data-sim-time={simTime}
								>
									<span className="lh-week-top">Day</span>
									<span className="lh-week-num">{night.day}</span>
									<Games night={night} />
									<Mine night={night} />
								</a>
							);
						})}
					</div>
				))}
			</Track>
		</div>
	);
};

export const WeekStrip = ({
	calendar,
	date,
	day,
	nights,
	pickers,
	recap,
	season,
	todayDate,
	todayDay,
}: {
	// The page's other pickers (season, conference), by the date.
	pickers?: ReactNode;
	recap?: ReactNode;
	// Dated nights with no calendar (the college Daily Schedule): today's.
	todayDate?: string;
	calendar:
		| {
				games: CalendarGame[];
				keyDates: CalendarKeyDate[];
				today: string | undefined;
		  }
		| undefined;
	date: string | undefined;
	day: number;
	nights: Night[];
	season: number;
	todayDay: number | undefined;
}) => {
	if (nights.length === 0) {
		return null;
	}
	if ((calendar || todayDate !== undefined) && date !== undefined) {
		return (
			<DatedStrip
				calendar={calendar}
				date={date}
				day={day}
				nights={nights}
				pickers={pickers}
				recap={recap}
				season={season}
				todayDate={todayDate}
			/>
		);
	}
	return (
		<DayNumberStrip
			day={day}
			nights={nights}
			pickers={pickers}
			recap={recap}
			season={season}
			todayDay={todayDay}
		/>
	);
};
