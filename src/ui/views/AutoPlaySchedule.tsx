import { useEffect, useMemo, useState, type ReactNode } from "react";
import {
	COURT3D_SPEEDS,
	parseCourt3DSpeed,
} from "../../common/court3dSpeeds.ts";
import { PHASE } from "../../common/constants.ts";
import { roomNow } from "../../common/roomClock.ts";
import {
	collegeAtOnce,
	pastDeadline,
	stopsAtPlayoffs,
} from "../../common/scheduleTime.ts";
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
	nightWaitsFor,
	type LeagueClock,
} from "../../common/leagueClock.ts";
import { useClockNow } from "../hooks/useClockNow.ts";
import { waitingForText } from "../util/autoPlayCountdownVisible.ts";
import {
	autoPlayScheduler,
	clockSpeed,
	isRealClock,
	newRule,
	simpleRule,
	withCollegeAtOnce,
	withRealClock,
	withStopAtPlayoffs,
	type AutoPlaySettings,
	type AutoPlayState,
	type ScheduleRule,
} from "../util/autoPlayScheduler.ts";
import {
	setServerAutoPlay,
	useServerAutoPlay,
} from "../util/serverAutoPlay.ts";
import { showNotification } from "../util/showNotification.ts";
import { FIRST_LIMITS } from "../../common/leagueServer.ts";
import type { StepLimits } from "../../common/types.ts";
import {
	FreeAgencyDayHelp,
	TimeLimitHelp,
} from "../components/MultiplayerHelp.tsx";
import { SimHereButton } from "../components/SimHereButton.tsx";
import {
	formatWhen,
	leagueDayName,
	ScheduleTable,
} from "../components/AutoPlayScheduleTable.tsx";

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

// How long the league waits for its GMs (server/steps.ts). Empty: there's no
// such limit.
const LimitInput = ({
	id,
	label,
	help,
	unit,
	value,
	disabled,
	onChange,
}: {
	id: string;
	label: string;
	help: ReactNode;
	unit: string;
	value: number | null;
	disabled: boolean;
	onChange: (value: number | null) => void;
}) => {
	const [text, setText] = useState(String(value ?? ""));
	useEffect(() => {
		setText(String(value ?? ""));
	}, [value]);
	return (
		<div className="mb-2">
			<label className="form-label mb-1" htmlFor={id}>
				{label}
			</label>
			{help}
			<div className="input-group" style={{ width: 150 }}>
				<input
					id={id}
					type="number"
					inputMode="numeric"
					min={1}
					className="form-control"
					disabled={disabled}
					placeholder="None"
					value={text}
					onChange={(event) => {
						setText(event.target.value);
						const v = Number.parseInt(event.target.value);
						if (event.target.value === "" && event.target.validity.valid) {
							onChange(null);
						} else if (v >= 1) {
							onChange(v);
						}
					}}
					onBlur={() => {
						setText(String(value ?? ""));
					}}
				/>
				<span className="input-group-text">{unit}</span>
			</div>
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

const MoreTime = ({ stepKey }: { stepKey: string }) => {
	const [asking, setAsking] = useState(false);
	return (
		<button
			type="button"
			className="btn btn-light-bordered text-nowrap ms-auto"
			disabled={asking}
			title="Give everybody the time limit once more"
			onClick={async () => {
				setAsking(true);
				try {
					await toWorker("main", "giveMoreTime", stepKey);
				} catch (error) {
					showNotification({ type: "error", text: error.message });
				}
				setAsking(false);
			}}
		>
			More time
		</button>
	);
};

const AutoPlaySchedule = () => {
	useTitleBar({ title: "Auto Play Scheduler" });

	const {
		lid,
		mpSyncActive,
		mpSyncIsHost,
		mpSyncServer,
		mpSyncHostName,
		mpAutoPlay,
		mpPhaseReady,
		teamInfoCache,
	} = useLocal([
		"lid",
		"mpSyncActive",
		"mpSyncIsHost",
		"mpSyncServer",
		"mpSyncHostName",
		"mpAutoPlay",
		"mpPhaseReady",
		"teamInfoCache",
	]);

	// Auto play advances the shared league, so only the device in charge of
	// simming can run it. (With a server of its own: a commissioner or a mod.)
	const setsIt = mpSyncIsHost;
	const eligible = mpSyncActive && setsIt;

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
	// schedule, whatever its own saved rules say - read only, but for a
	// commissioner of a league with a server of its own (serverAutoPlay.ts).
	const readOnly = mpSyncActive && !setsIt;
	const onServer = mpSyncServer && setsIt;
	const following = readOnly || onServer;
	const { setting } = useServerAutoPlay();
	const on = following
		? (setting ?? mpAutoPlay)?.enabled === true
		: settings.enabled;
	let rules = settings.rules;
	if (readOnly) {
		rules = on ? (mpAutoPlay?.scheduleRules ?? []) : [];
	} else if (onServer) {
		// (One that has never had any starts from this device's.)
		const theirs = setting?.rules ?? mpAutoPlay?.scheduleRules;
		rules = theirs?.length ? theirs : settings.rules;
	}
	const nextRunAt = following ? mpAutoPlay?.nextRunAt : state.nextRunAt;
	const limits = setting?.limits ?? mpAutoPlay?.limits ?? FIRST_LIMITS;
	const realClock = isRealClock(rules);
	// A device's countdown never plays the playoffs.
	const alwaysStops = !mpSyncServer && !realClock;
	const clock = following ? mpAutoPlay?.clock : state.clock;
	// (A playoff night at its end, its users' own games still to play.)
	const waitingFor = on
		? nightWaitsFor(following ? (mpAutoPlay ?? {}) : state, now)
		: undefined;
	const waiting = waitingFor !== undefined;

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
		if (!preview || waiting) {
			return undefined;
		}
		if (
			preview.phase === PHASE.PLAYOFFS &&
			(alwaysStops || stopsAtPlayoffs(rules))
		) {
			return undefined;
		}
		return projectScheduleRows({
			rules,
			from: new Date(nextDayFrom(clock, roomNow())),
			max: MAX_SIMS,
			upcomingDays: preview.upcomingDays,
			amountDays: preview.amountDays,
			afterDeadline: pastDeadline(preview.phase),
		});
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [preview, rulesKey, clock?.opensAt, minute, waiting, alwaysStops]);

	const setRules = (next: ScheduleRule[]) => {
		if (onServer) {
			setServerAutoPlay({ enabled: on, rules: next.map(simpleRule), limits });
		} else {
			autoPlayScheduler.setRules(next.map(simpleRule));
		}
	};
	const setOn = (enabled: boolean) => {
		if (onServer) {
			setServerAutoPlay({ enabled, rules: rules.map(simpleRule), limits });
		} else if (enabled) {
			autoPlayScheduler.start();
		} else {
			autoPlayScheduler.stop("Turned off");
		}
	};
	const setLimit = (limit: Partial<StepLimits>) => {
		setServerAutoPlay({
			enabled: on,
			rules: rules.map(simpleRule),
			limits: { ...limits, ...limit },
		});
	};
	const setRule = (id: string, patch: Partial<ScheduleRule>) =>
		setRules(rules.map((r) => (r.id === id ? { ...r, ...patch } : r)));

	const today = preview?.upcomingDays[0];
	const pausedReason = following ? mpAutoPlay?.paused : state.pausedReason;
	// What it waits for its GMs to do, and when it goes on without them.
	const step = on && mpSyncServer ? mpAutoPlay?.step : undefined;
	const waitedFor =
		waitingFor ??
		mpPhaseReady?.teams.filter((t) => !t.ready && !t.away).map((t) => t.tid);
	let status;
	if (step) {
		status = (
			<>
				{waitedFor?.length ? (
					<div>
						<b>{waitingForText(waitedFor, teamInfoCache)}</b>
					</div>
				) : null}
				Goes on in <b>{formatCountdown(step.till - now)}</b> (
				{formatWhen(step.till)})
			</>
		);
	} else if (waitingFor) {
		status = (
			<>
				<b>{waitingForText(waitingFor, teamInfoCache)}</b>
				{today ? ` · ${leagueDayName(today)}` : null}
			</>
		);
	} else if (on && nextRunAt !== undefined && clock) {
		status = (
			<ClockStatus
				clock={clock}
				day={today ? leagueDayName(today) : undefined}
			/>
		);
	} else if (on && nextRunAt !== undefined) {
		status = (
			<>
				Next sim in <b>{formatCountdown(nextRunAt - now)}</b> (
				{formatWhen(nextRunAt)})
			</>
		);
	} else if (on) {
		status = pausedReason ?? "Paused";
	} else {
		status = (
			<>
				Auto play is <b>off</b>
				{pausedReason && pausedReason !== "Turned off"
					? `. ${pausedReason}`
					: null}
			</>
		);
	}

	return (
		<div style={{ maxWidth: 440 }}>
			{readOnly ? (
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
				{readOnly ? null : on ? (
					<button
						type="button"
						className="btn btn-danger"
						onClick={() => setOn(false)}
					>
						Stop
					</button>
				) : (
					<button
						type="button"
						className="btn btn-primary"
						disabled={!eligible}
						onClick={() => setOn(true)}
					>
						Start
					</button>
				)}
				<div>{status}</div>
				{step && onServer ? <MoreTime stepKey={step.key} /> : null}
			</div>

			{__SPORT === "basketball" && (!readOnly || realClock) ? (
				<Switch
					id="ap-real-clock"
					label="Real clock"
					title="Games sim at their tip times"
					checked={realClock}
					disabled={readOnly}
					onChange={(on) => {
						if (onServer) {
							setRules(withRealClock(rules, on));
						} else {
							autoPlayScheduler.setRealClock(on);
						}
					}}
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

			{preview?.collegeOnlyDays && (!readOnly || collegeAtOnce(rules)) ? (
				<Switch
					id="ap-college-at-once"
					label="Sim college-only days right away"
					title="Days without NBA games, like the All-Star break, don't take a turn"
					checked={collegeAtOnce(rules)}
					disabled={readOnly}
					onChange={(on) => {
						if (onServer) {
							setRules(withCollegeAtOnce(rules, on));
						} else {
							autoPlayScheduler.setCollegeAtOnce(on);
						}
					}}
				/>
			) : null}

			{readOnly && rules.length === 0 ? null : (
				<Switch
					id="ap-stop-at-playoffs"
					label="Stop when the regular season ends"
					title={
						alwaysStops
							? "Only the real clock plays the playoffs"
							: "Auto play turns off before the playoffs"
					}
					checked={alwaysStops || stopsAtPlayoffs(rules)}
					disabled={readOnly || alwaysStops}
					onChange={(on) => {
						if (onServer) {
							setRules(withStopAtPlayoffs(rules, on));
						} else {
							autoPlayScheduler.setStopAtPlayoffs(on);
						}
					}}
				/>
			)}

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
						disabled={readOnly}
						value={clockSpeed(rules)}
						onChange={(event) => {
							const speed3d = parseCourt3DSpeed(event.target.value);
							if (onServer) {
								setRules(rules.map((rule) => ({ ...rule, speed3d })));
							} else {
								autoPlayScheduler.setClockSpeed(speed3d);
							}
						}}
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
							{readOnly ? null : (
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
						disabled={readOnly}
						onChange={(patch) => setRule(rule.id, patch)}
					/>
				</div>
			))}

			{readOnly ? null : (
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
								...(collegeAtOnce(rules) ? { collegeAtOnce: true } : {}),
								...(stopsAtPlayoffs(rules) ? { stopAtPlayoffs: true } : {}),
							},
						])
					}
				>
					Add rule
				</button>
			)}

			{mpSyncServer ? (
				<div className="border-top pt-2 mt-3">
					<LimitInput
						id="ap-limit-step"
						label="Time limit"
						help={<TimeLimitHelp />}
						unit="hours"
						value={limits.step}
						disabled={readOnly}
						onChange={(step) => setLimit({ step })}
					/>
					<LimitInput
						id="ap-limit-fa"
						label="Free agency day every"
						help={<FreeAgencyDayHelp />}
						unit="hours"
						value={limits.faDay}
						disabled={readOnly}
						onChange={(faDay) => setLimit({ faDay })}
					/>
				</div>
			) : null}

			{schedule && schedule.length > 0 ? (
				<>
					<h2 className="h5 mt-4">Schedule</h2>
					<div
						className="table-responsive table-scrollbox"
						style={{ maxHeight: 480 }}
					>
						<ScheduleTable
							className="table table-sm table-striped mb-0"
							now={now}
							realClock={realClock}
							rows={schedule}
						/>
					</div>
				</>
			) : null}
		</div>
	);
};

export default AutoPlaySchedule;
