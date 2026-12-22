import { useEffect, useMemo, useState, type ReactNode } from "react";
import { PHASE } from "../../common/constants.ts";
import { formatGameDate } from "../../common/calendarDates.ts";
import {
	COURT3D_SPEEDS,
	parseCourt3DSpeed,
} from "../../common/court3dSpeeds.ts";
import { roomNow } from "../../common/roomClock.ts";
import { toWorker } from "../util/toWorker.ts";
import { useLeagueRefresh } from "../util/leagueRefresh.ts";
import {
	projectScheduleRows,
	type AutoPlayPreviewData,
} from "../../common/autoPlayPreview.ts";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { useLocal } from "../util/local.ts";
import {
	formatClock,
	nextDayFrom,
	type LeagueClock,
} from "../../common/leagueClock.ts";
import { useClockNow } from "../hooks/useClockNow.ts";
import {
	autoPlayScheduler,
	clockSpeed,
	isRealClock,
	newRule,
	simpleRule,
	type AutoPlaySettings,
	type AutoPlayState,
	type ScheduleRule,
} from "../util/autoPlayScheduler.ts";
import { SimHereButton } from "../components/SimHereButton.tsx";

const formatCountdown = (ms: number) => {
	const s = Math.max(0, Math.round(ms / 1000));
	const days = Math.floor(s / 86400);
	const h = Math.floor((s % 86400) / 3600);
	const m = Math.floor((s % 3600) / 60);
	const sec = s % 60;
	if (days > 0) {
		return `${days}d ${h}h`;
	}
	if (h > 0) {
		return `${h}h ${m}m`;
	}
	return `${m}:${sec.toString().padStart(2, "0")}`;
};

const startOfDay = (ts: number) => new Date(ts).setHours(0, 0, 0, 0);

// "2:15 PM", or "Tue 9:00 AM" when it isn't today.
const formatWhen = (ts: number) => {
	const d = new Date(ts);
	const time = d.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
	return d.toDateString() === new Date(roomNow()).toDateString()
		? time
		: `${d.toLocaleDateString([], { weekday: "short" })} ${time}`;
};

// The real day a sim falls on: "Today", "Tomorrow", "Wed", or "Wed 12/16"
// beyond the coming week.
const formatSimDay = (ts: number, now: number) => {
	const days = Math.round((startOfDay(ts) - startOfDay(now)) / 86_400_000);
	if (days <= 0) {
		return "Today";
	}
	if (days === 1) {
		return "Tomorrow";
	}
	const weekday = new Date(ts).toLocaleDateString([], { weekday: "short" });
	return days < 7
		? weekday
		: `${weekday} ${new Date(ts).toLocaleDateString([], { month: "numeric", day: "numeric" })}`;
};

// Far enough for the rest of a regular season at one sim a night.
const MAX_SIMS = 400;

// A minutes box that can be cleared while typing; only whole numbers of at
// least 1 reach the schedule.
const MinutesInput = ({
	id,
	value,
	disabled,
	onChange,
}: {
	id: string;
	value: number;
	disabled: boolean;
	onChange: (value: number) => void;
}) => {
	const [text, setText] = useState(String(value));
	useEffect(() => {
		setText(String(value));
	}, [value]);
	return (
		<div className="input-group" style={{ width: 130 }}>
			<input
				id={id}
				type="number"
				inputMode="numeric"
				min={1}
				className="form-control"
				disabled={disabled}
				value={text}
				onChange={(event) => {
					setText(event.target.value);
					const v = Number.parseInt(event.target.value);
					if (!Number.isNaN(v) && v >= 1) {
						onChange(v);
					}
				}}
				onBlur={() => {
					setText(String(value));
				}}
			/>
			<span className="input-group-text">min</span>
		</div>
	);
};

const TimeInput = ({
	value,
	disabled,
	onChange,
	label,
}: {
	value: string;
	disabled: boolean;
	onChange: (value: string) => void;
	label: string;
}) => (
	<input
		type="time"
		className="form-control"
		style={{ width: "auto" }}
		aria-label={label}
		disabled={disabled}
		value={value}
		onChange={(event) => {
			if (/^\d{2}:\d{2}$/.test(event.target.value)) {
				onChange(event.target.value);
			}
		}}
	/>
);

// The league's time and day, and when the day ends - or when the next starts.
const ClockStatus = ({
	clock,
	day,
}: {
	clock: LeagueClock;
	day: string | undefined;
}) => {
	const now = useClockNow(clock);
	const starting = now < clock.opensAt;
	const at = starting ? clock.opensAt : clock.closesAt;
	return (
		<>
			{starting ? null : (
				<div>
					<b>{formatClock(clock, now)}</b>
					{day !== undefined ? ` · ${day}` : null}
				</div>
			)}
			{starting ? "Next day starts" : "Day ends"} in{" "}
			<b>{formatCountdown(at - now)}</b> ({formatWhen(at)})
		</>
	);
};

const Switch = ({
	id,
	label,
	title,
	checked,
	disabled,
	onChange,
}: {
	id: string;
	label: string;
	title?: string;
	checked: boolean;
	disabled?: boolean;
	onChange: (checked: boolean) => void;
}) => (
	<div className="form-check form-switch mb-2" title={title}>
		<input
			className="form-check-input"
			type="checkbox"
			role="switch"
			id={id}
			checked={checked}
			disabled={disabled}
			onChange={(event) => onChange(event.target.checked)}
		/>
		<label className="form-check-label" htmlFor={id}>
			{label}
		</label>
	</div>
);

const DAYS = ["Su", "Mo", "Tu", "We", "Th", "Fr", "Sa"];

const Row = ({
	label,
	htmlFor,
	children,
}: {
	label: string;
	htmlFor?: string;
	children: ReactNode;
}) => (
	<div className="d-flex align-items-center gap-2 mb-2">
		<label
			className="form-label mb-0 flex-shrink-0"
			style={{ width: 60 }}
			htmlFor={htmlFor}
		>
			{label}
		</label>
		{children}
	</div>
);

const RuleForm = ({
	rule,
	disabled,
	onChange,
}: {
	rule: ScheduleRule;
	disabled: boolean;
	onChange: (patch: Partial<ScheduleRule>) => void;
}) => {
	// No days picked means every day, shown as all of them on.
	const days = rule.days.length === 0 ? [0, 1, 2, 3, 4, 5, 6] : rule.days;
	return (
		<>
			<Row label="Every" htmlFor={`ap-every-${rule.id}`}>
				<MinutesInput
					id={`ap-every-${rule.id}`}
					value={rule.everyMinutes}
					disabled={disabled}
					onChange={(everyMinutes) => onChange({ everyMinutes })}
				/>
			</Row>
			<Row label="Days">
				<div className="btn-group btn-group-sm" role="group">
					{DAYS.map((name, d) => {
						const on = days.includes(d);
						return (
							<button
								key={d}
								type="button"
								className={`btn ${on ? "btn-primary" : "btn-light-bordered"}`}
								style={{ minWidth: 34 }}
								disabled={disabled}
								aria-pressed={on}
								onClick={() => {
									const next = on
										? days.filter((x) => x !== d)
										: [...days, d].sort((x, y) => x - y);
									if (next.length > 0) {
										onChange({ days: next.length === 7 ? [] : next });
									}
								}}
							>
								{name}
							</button>
						);
					})}
				</div>
			</Row>
			<Row label="From">
				<TimeInput
					label="From"
					value={rule.start}
					disabled={disabled}
					onChange={(start) => onChange({ start })}
				/>
				<span>to</span>
				<TimeInput
					label="To"
					value={rule.end}
					disabled={disabled}
					onChange={(end) => onChange({ end })}
				/>
			</Row>
			<Row label="Season" htmlFor={`ap-season-${rule.id}`}>
				<select
					id={`ap-season-${rule.id}`}
					className="form-select"
					style={{ width: "auto" }}
					disabled={disabled}
					value={rule.season ?? "all"}
					onChange={(event) => {
						const value = event.target.value;
						onChange({
							season:
								value === "before" || value === "after" ? value : undefined,
						});
					}}
				>
					<option value="all">Whole season</option>
					<option value="before">Before trade deadline</option>
					<option value="after">After trade deadline</option>
				</select>
			</Row>
		</>
	);
};

const AutoPlaySchedule = () => {
	useTitleBar({ title: "Auto Play Scheduler" });

	const { lid, mpSyncActive, mpSyncIsHost, mpSyncHostName, mpAutoPlay } =
		useLocal([
			"lid",
			"mpSyncActive",
			"mpSyncIsHost",
			"mpSyncHostName",
			"mpAutoPlay",
		]);

	// Auto play advances the shared league, so only the device in charge of
	// simming can run it.
	const eligible = !!mpSyncActive && !!mpSyncIsHost;

	const [settings, setSettings] = useState<AutoPlaySettings>(
		autoPlayScheduler.settings,
	);
	const [state, setState] = useState<AutoPlayState>(autoPlayScheduler.state);
	useEffect(() => {
		if (typeof lid === "number") {
			autoPlayScheduler.loadForLeague(lid);
		}
		setSettings({ ...autoPlayScheduler.settings });
		setState({ ...autoPlayScheduler.state });
		return autoPlayScheduler.subscribe((s, st) => {
			setSettings({ ...s });
			setState({ ...st });
		});
	}, [lid]);

	const [now, setNow] = useState(() => roomNow());
	useEffect(() => {
		const id = setInterval(() => setNow(roomNow()), 1000);
		return () => clearInterval(id);
	}, []);

	// Somebody else is in charge of simming: this device shows the room's
	// schedule, read only, whatever its own saved rules say.
	const following = !!mpSyncActive && !mpSyncIsHost;
	const roomOn = !!mpAutoPlay?.enabled;
	const rules: ScheduleRule[] = following
		? roomOn
			? (mpAutoPlay?.scheduleRules ?? [])
			: []
		: settings.rules;
	const on = following ? roomOn : settings.enabled;
	const nextRunAt = following ? mpAutoPlay?.nextRunAt : state.nextRunAt;
	const realClock = isRealClock(rules);
	const clock = following ? mpAutoPlay?.clock : state.clock;

	// The days left, asked again whenever the league moves on.
	const leagueRefresh = useLeagueRefresh();
	const [preview, setPreview] = useState<AutoPlayPreviewData | undefined>();
	useEffect(() => {
		let cancelled = false;
		(async () => {
			try {
				const data = (await toWorker(
					"main",
					"getAutoPlayPreview",
					undefined,
				)) as AutoPlayPreviewData;
				if (!cancelled) {
					setPreview(data);
				}
			} catch (error) {
				console.error("Failed to load auto play schedule", error);
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [lid, leagueRefresh, state.runCount]);

	// Shown as switched at once, till the league has it.
	const [simAtTip, setSimAtTip] = useState<boolean | undefined>();
	useEffect(() => {
		setSimAtTip(preview?.simAtTip);
	}, [preview]);

	// Each sim to come. A stop the room has to ready up for keeps its row, and
	// the sims after it are timed as if everyone readied up at once.
	const minute = Math.floor(now / 60_000);
	const rulesKey = JSON.stringify(rules);
	const schedule = useMemo(() => {
		if (!preview) {
			return undefined;
		}
		return projectScheduleRows({
			rules,
			from: new Date(nextDayFrom(clock, roomNow())),
			max: MAX_SIMS,
			upcomingDays: preview.upcomingDays,
			amountDays: preview.amountDays,
			afterDeadline: preview.phase === PHASE.AFTER_TRADE_DEADLINE,
		});
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [preview, rulesKey, clock?.opensAt, minute]);

	const dayName = (day: { day: number; date?: string }) =>
		day.date !== undefined
			? formatGameDate(day.date, "monthDay")
			: `Day ${day.day}`;

	const setRules = (next: ScheduleRule[]) =>
		autoPlayScheduler.setRules(next.map(simpleRule));
	const setRule = (id: string, patch: Partial<ScheduleRule>) =>
		setRules(rules.map((r) => (r.id === id ? { ...r, ...patch } : r)));

	const today = preview?.upcomingDays[0];
	let status;
	if (on && nextRunAt !== undefined && clock) {
		status = (
			<ClockStatus clock={clock} day={today ? dayName(today) : undefined} />
		);
	} else if (on && nextRunAt !== undefined) {
		status = (
			<>
				Next sim in <b>{formatCountdown(nextRunAt - now)}</b> (
				{formatWhen(nextRunAt)})
			</>
		);
	} else if (on) {
		status = following ? "Paused" : (state.pausedReason ?? "Paused");
	} else {
		status = (
			<>
				Auto play is <b>off</b>
				{!following && state.pausedReason && state.pausedReason !== "Turned off"
					? `. ${state.pausedReason}`
					: null}
			</>
		);
	}

	return (
		<div style={{ maxWidth: 440 }}>
			{mpSyncActive && !mpSyncIsHost ? (
				<div className="alert alert-secondary d-flex flex-wrap align-items-center gap-2 py-2">
					<div className="flex-grow-1">
						{mpSyncHostName
							? `${mpSyncHostName} is in charge of simming`
							: "Nobody is in charge of simming"}
					</div>
					<SimHereButton />
				</div>
			) : null}

			<div className="d-flex align-items-center gap-3 mb-3">
				{following ? null : settings.enabled ? (
					<button
						type="button"
						className="btn btn-danger"
						onClick={() => autoPlayScheduler.stop("Turned off")}
					>
						Stop
					</button>
				) : (
					<button
						type="button"
						className="btn btn-primary"
						disabled={!eligible}
						onClick={() => autoPlayScheduler.start()}
					>
						Start
					</button>
				)}
				<div>{status}</div>
			</div>

			{__SPORT === "basketball" && (!following || realClock) ? (
				<Switch
					id="ap-real-clock"
					label="Real clock"
					title="Games sim at their tip times"
					checked={realClock}
					disabled={following}
					onChange={(on) => autoPlayScheduler.setRealClock(on)}
				/>
			) : null}
			{realClock && simAtTip !== undefined ? (
				<Switch
					id="ap-sim-at-tip"
					label="Sim my games at tip"
					checked={simAtTip}
					onChange={(value) => {
						setSimAtTip(value);
						void toWorker("main", "updateSimAtTip", value);
					}}
				/>
			) : null}

			{realClock ? (
				<div className="d-flex align-items-center gap-2 mb-3">
					<label className="form-label mb-0" htmlFor="ap-3d-speed">
						3D speed
					</label>
					<select
						id="ap-3d-speed"
						className="form-select"
						style={{ width: "auto" }}
						title="Faster shows more plays, from the next tip on"
						disabled={following}
						value={clockSpeed(rules)}
						onChange={(event) =>
							autoPlayScheduler.setClockSpeed(
								parseCourt3DSpeed(event.target.value),
							)
						}
					>
						{COURT3D_SPEEDS.map((speed) => (
							<option key={speed} value={speed}>
								{speed}x
							</option>
						))}
					</select>
				</div>
			) : null}

			{rules.map((rule, i) => (
				<div
					key={rule.id}
					className={i > 0 ? "border-top pt-2 mt-3" : undefined}
				>
					{rules.length > 1 ? (
						<div className="d-flex align-items-center mb-2">
							<h3 className="h6 mb-0">Rule {i + 1}</h3>
							{following ? null : (
								<button
									type="button"
									className="btn btn-sm btn-link ms-auto p-0"
									onClick={() =>
										setRules(rules.filter((r) => r.id !== rule.id))
									}
								>
									Remove
								</button>
							)}
						</div>
					) : null}
					<RuleForm
						rule={rule}
						disabled={following}
						onChange={(patch) => setRule(rule.id, patch)}
					/>
				</div>
			))}

			{following ? null : (
				<button
					type="button"
					className="btn btn-light-bordered btn-sm mt-2"
					onClick={() =>
						setRules([
							...rules,
							{
								...newRule(),
								mode: realClock ? "clock" : "every",
								...(realClock ? { speed3d: clockSpeed(rules) } : {}),
							},
						])
					}
				>
					Add rule
				</button>
			)}

			{schedule && schedule.length > 0 ? (
				<>
					<h2 className="h5 mt-4">Schedule</h2>
					<div
						className="table-responsive table-scrollbox"
						style={{ maxHeight: 480 }}
					>
						<table className="table table-sm table-striped mb-0">
							<thead>
								<tr>
									<th>{realClock ? "Starts" : "Sim"}</th>
									<th>League day</th>
									<th className="text-end">Games</th>
								</tr>
							</thead>
							<tbody>
								{schedule.map((row, i) => {
									if (row.type === "stop") {
										return (
											<tr key={i}>
												<td colSpan={3} className="text-body-secondary">
													Stops before {dayName(row.day)} until everyone readies
													up
												</td>
											</tr>
										);
									}
									const { sim } = row;
									// (A day on the real clock is on from its start.)
									const at = sim.opensAt ?? sim.at;
									const time = new Date(at).toLocaleTimeString([], {
										hour: "numeric",
										minute: "2-digit",
									});
									return (
										<tr key={i}>
											<td className="text-nowrap">
												{formatSimDay(at, now)} {time}
											</td>
											<td>
												{sim.fromDate !== undefined
													? formatGameDate(sim.fromDate, "monthDay")
													: `Day ${sim.fromDay}`}
												{sim.events.length > 0 ? (
													<span className="text-body-secondary">
														{" "}
														{sim.events.join(", ")}
													</span>
												) : null}
											</td>
											<td className="text-end">{sim.numGames}</td>
										</tr>
									);
								})}
							</tbody>
						</table>
					</div>
				</>
			) : null}
		</div>
	);
};

export default AutoPlaySchedule;
