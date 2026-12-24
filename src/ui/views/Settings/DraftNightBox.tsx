import type { CSSProperties } from "react";
import {
	DRAFT_STARTS,
	parseDraftHours,
	parseDraftTime,
	timeOfDayIn,
	type DraftStart,
} from "../../../common/draftTimes.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import type { State } from "./SettingsForm.tsx";
import type { HandleChangeRaw } from "./SettingsFormOptions.tsx";

// WHEN AN ONLINE LEAGUE DRAFTS (common/draftTimes.ts), in League Settings. A
// time of day is shown as this device's clock has it, and one typed here is on
// this device's clock.

type Props = {
	disabled: boolean;
	handleChangeRaw: HandleChangeRaw;
	id: string;
	inputStyle: CSSProperties;
	state: State;
};

const HERE = Intl.DateTimeFormat().resolvedOptions().timeZone;

// (One nobody has typed yet is on the clock auto play goes by.)
const useTheirZone = () =>
	useLocal(["mpAutoPlay"]).mpAutoPlay?.timeZone ?? HERE;

const STARTS: Record<DraftStart, string> = {
	time: "At a set time",
	ready: "When everybody is ready",
	manual: "When one of you starts it",
};

export const DraftStartField = ({
	disabled,
	handleChangeRaw,
	id,
	state,
}: Props) => {
	const time = parseDraftTime(state.draftStartTime, useTheirZone());
	return (
		<div className="d-flex gap-1">
			<select
				className="form-select"
				disabled={disabled}
				id={id}
				onChange={(event) => {
					handleChangeRaw("draftStart")(event.target.value);
				}}
				value={state.draftStart}
			>
				{DRAFT_STARTS.map((key) => (
					<option key={key} value={key}>
						{STARTS[key]}
					</option>
				))}
			</select>
			{state.draftStart === "time" ? (
				<input
					aria-label="Start time"
					className="form-control"
					disabled={disabled}
					onChange={(event) => {
						handleChangeRaw("draftStartTime")(`${event.target.value} ${HERE}`);
					}}
					required
					style={{ width: 130 }}
					type="time"
					value={time ? timeOfDayIn(time, HERE) : ""}
				/>
			) : null}
		</div>
	);
};

// ---------------------------------------------------------------- PER PICK

type Unit = "min" | "hours";
type Entry = [n: string, unit: Unit];

export const pickTimes = {
	stringify: (times: unknown) =>
		JSON.stringify(
			(times as (number | null)[]).map((time): Entry =>
				time === null
					? ["", "min"]
					: time % 60 === 0
						? [String(time / 60), "hours"]
						: [String(time), "min"],
			),
		),
	parse: (value: string) =>
		(JSON.parse(value) as Entry[]).map(([n, unit]) => {
			if (n.trim() === "") {
				return null;
			}
			const time = helpers.localeParseFloat(n);
			if (!(time > 0)) {
				throw new Error(`"${n}" is not a valid time`);
			}
			return unit === "hours" ? time * 60 : time;
		}),
};

const PickTime = ({
	disabled,
	entry: [n, unit],
	id,
	label,
	onChange,
	style,
}: {
	disabled: boolean;
	entry: Entry;
	id: string;
	label: string;
	onChange: (entry: Entry) => void;
	style: CSSProperties;
}) => (
	<div className="input-group" style={style}>
		<input
			className="form-control"
			disabled={disabled}
			id={id}
			inputMode="decimal"
			onChange={(event) => onChange([event.target.value, unit])}
			placeholder="No limit"
			type="text"
			value={n}
		/>
		<select
			aria-label={`${label} unit`}
			className="form-select"
			disabled={disabled}
			onChange={(event) => onChange([n, event.target.value as Unit])}
			value={unit}
		>
			<option value="min">min</option>
			<option value="hours">hours</option>
		</select>
	</div>
);

const pickTimeStyle = { maxWidth: 200 };

export const PickTimeField = ({
	disabled,
	handleChangeRaw,
	id,
	state,
}: Props) => {
	const [first, ...rest] = JSON.parse(state.draftPickTime) as Entry[];
	return (
		<PickTime
			disabled={disabled}
			entry={first!}
			id={id}
			label="Time per pick"
			onChange={(entry) => {
				handleChangeRaw("draftPickTime")(JSON.stringify([entry, ...rest]));
			}}
			style={pickTimeStyle}
		/>
	);
};

export const PickTimeRounds = ({
	disabled,
	handleChangeRaw,
	id,
	state,
}: Props) => {
	const entries = JSON.parse(state.draftPickTime) as Entry[];
	const set = (next: Entry[]) => {
		handleChangeRaw("draftPickTime")(JSON.stringify(next));
	};
	return (
		<>
			{entries.slice(1).map((entry, i) => {
				const round = i + 2;
				const isLast = round === entries.length;
				const label = `Round ${round}${isLast ? " on" : ""}`;
				return (
					<div className="d-flex align-items-center mt-1 ps-3" key={round}>
						<label
							className="form-label mb-0 me-auto"
							htmlFor={`${id}-${round}`}
						>
							{label}
						</label>
						<PickTime
							disabled={disabled}
							entry={entry}
							id={`${id}-${round}`}
							label={label}
							onChange={(changed) => {
								set(entries.with(round - 1, changed));
							}}
							style={pickTimeStyle}
						/>
					</div>
				);
			})}
			{disabled ? null : (
				<div className="d-flex justify-content-end gap-2 mt-1">
					{entries.length > 1 ? (
						<button
							className="btn btn-sm btn-link p-0"
							onClick={() => {
								set(entries.slice(0, -1));
							}}
							type="button"
						>
							Remove round {entries.length}
						</button>
					) : null}
					<button
						className="btn btn-sm btn-link p-0"
						onClick={() => {
							set([...entries, entries.at(-1)!]);
						}}
						type="button"
					>
						Set round {entries.length + 1}
					</button>
				</div>
			)}
		</>
	);
};

// ------------------------------------------------------------- CLOCK HOURS

export const clockHours = {
	parse: (value: string) => {
		const [hours = ""] = value.split(" ");
		if (hours === "" || hours === "-") {
			return "";
		}
		if (hours.startsWith("-") || hours.endsWith("-")) {
			throw new Error("Set both times, or neither for all day");
		}
		return value;
	},
};

export const ClockHoursField = ({
	disabled,
	handleChangeRaw,
	id,
	state,
}: Props) => {
	const theirZone = useTheirZone();
	const parsed = parseDraftHours(state.draftClock, theirZone);
	// (While only one of them is typed.)
	const [from = "", to = ""] = parsed
		? [parsed.from, parsed.to].map((minutes) =>
				timeOfDayIn({ minutes, timeZone: parsed.timeZone }, HERE),
			)
		: state.draftClock.split(" ")[0]!.split("-");
	const time = (label: string, value: string, set: (to: string) => string) => (
		<input
			aria-label={label}
			className="form-control"
			disabled={disabled}
			id={label === "From" ? id : undefined}
			onChange={(event) => {
				handleChangeRaw("draftClock")(`${set(event.target.value)} ${HERE}`);
			}}
			style={{ width: 130 }}
			type="time"
			value={value}
		/>
	);
	return (
		<div className="d-flex align-items-center gap-1">
			{time("From", from, (from) => `${from}-${to}`)}
			to
			{time("To", to, (to) => `${from}-${to}`)}
		</div>
	);
};
