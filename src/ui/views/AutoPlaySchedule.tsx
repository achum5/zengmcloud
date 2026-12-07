import { useEffect, useState, type ReactNode } from "react";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { useLocal } from "../util/local.ts";
import {
	autoPlayScheduler,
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

// "2:15 PM", or "Tue 9:00 AM" when it isn't today.
const formatWhen = (ts: number) => {
	const d = new Date(ts);
	const time = d.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
	return d.toDateString() === new Date().toDateString()
		? time
		: `${d.toLocaleDateString([], { weekday: "short" })} ${time}`;
};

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

	const [now, setNow] = useState(() => Date.now());
	useEffect(() => {
		const id = setInterval(() => setNow(Date.now()), 1000);
		return () => clearInterval(id);
	}, []);

	// Somebody else runs the room's timer: show theirs, read only.
	const following = !!mpSyncActive && !mpSyncIsHost && !!mpAutoPlay?.enabled;
	const rules: ScheduleRule[] = following
		? (mpAutoPlay?.scheduleRules ?? [])
		: settings.rules;
	const on = following || settings.enabled;
	const nextRunAt = following ? mpAutoPlay?.nextRunAt : state.nextRunAt;

	const setRules = (next: ScheduleRule[]) =>
		autoPlayScheduler.setRules(next.map(simpleRule));
	const setRule = (id: string, patch: Partial<ScheduleRule>) =>
		setRules(rules.map((r) => (r.id === id ? { ...r, ...patch } : r)));

	let status;
	if (on && nextRunAt !== undefined) {
		status = (
			<>
				Next sim in <b>{formatCountdown(nextRunAt - now)}</b> (
				{formatWhen(nextRunAt)})
			</>
		);
	} else if (on) {
		status = state.pausedReason ?? "Paused";
	} else {
		status = (
			<>
				Auto play is <b>off</b>
				{state.pausedReason && state.pausedReason !== "Turned off"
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
					onClick={() => setRules([...rules, newRule()])}
				>
					Add rule
				</button>
			)}
		</div>
	);
};

export default AutoPlaySchedule;
