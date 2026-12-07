import { useState } from "react";
import { useLocal } from "../../util/local.ts";
import { orderBy } from "../../../common/utils.ts";
import {
	COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
	COLLEGE_SAVE_REPLAYS_DRAMATIC,
	COLLEGE_SAVE_REPLAYS_EVENTS,
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	COLLEGE_SAVE_REPLAYS_SECOND,
	SAVE_REPLAYS_ALL_PLAYOFFS,
	SAVE_REPLAYS_ALL_STAR,
	SAVE_REPLAYS_DRAMATIC,
} from "../../../common/constants.ts";
import { SCHOOL_TID_OFFSET } from "../../../common/college.ts";

const FEATS_TITLE =
	"Any game with a statistical feat or a game winner/tyer. Slower sims: every game generates play-by-play to find out.";

const parseTids = (value: string) => {
	try {
		const parsed = JSON.parse(value);
		return Array.isArray(parsed)
			? parsed.filter((x): x is number => typeof x === "number")
			: [];
	} catch {
		return [];
	}
};

type Option = { tid: number; label: string; title?: string };

// One box: the whole-kind picks, then every team. Its value round-trips as
// a JSON string of IDs (the jsonString setting type).
const ReplaysBox = ({
	disabled,
	filter,
	heading,
	idPrefix,
	kinds,
	teams,
	value,
	onChange,
}: {
	disabled: boolean;
	filter?: boolean;
	heading?: string;
	idPrefix: string;
	kinds: Option[];
	teams: Option[];
	value: string;
	onChange: (value: string) => void;
}) => {
	const [search, setSearch] = useState("");

	const selected = parseTids(value);
	const selectedSet = new Set(selected);

	const setTids = (tids: number[]) => {
		onChange(JSON.stringify([...tids].sort((a, b) => a - b)));
	};

	const toggle = (tid: number) => {
		setTids(
			selectedSet.has(tid)
				? selected.filter((x) => x !== tid)
				: [...selected, tid],
		);
	};

	const words = search.toLowerCase().split(" ").filter(Boolean);
	const shownTeams =
		words.length === 0
			? teams
			: teams.filter((t) =>
					words.every((word) => t.label.toLowerCase().includes(word)),
				);

	const checkbox = (option: Option) => (
		<div key={option.tid} className="form-check mb-0 flex-shrink-0">
			<input
				className="form-check-input"
				type="checkbox"
				id={`${idPrefix}-${option.tid}`}
				disabled={disabled}
				checked={selectedSet.has(option.tid)}
				onChange={() => toggle(option.tid)}
			/>
			<label
				className="form-check-label"
				htmlFor={`${idPrefix}-${option.tid}`}
				title={option.title}
			>
				{option.label}
			</label>
		</div>
	);

	return (
		<div style={{ flex: "1 1 0", minWidth: 0, maxWidth: 420 }}>
			{heading ? <div className="fw-bold mb-1">{heading}</div> : null}
			<div className="d-flex gap-2 mb-2">
				<button
					type="button"
					className="btn btn-secondary btn-sm"
					disabled={disabled}
					onClick={() =>
						setTids([
							...kinds.map((k) => k.tid).filter((tid) => selectedSet.has(tid)),
							...teams.map((t) => t.tid),
						])
					}
				>
					Select all
				</button>
				<button
					type="button"
					className="btn btn-secondary btn-sm"
					disabled={disabled || selected.length === 0}
					onClick={() => setTids([])}
				>
					Clear
				</button>
			</div>
			<div
				className="d-flex flex-column gap-1 border rounded p-2"
				style={{ maxHeight: 260, overflowY: "auto" }}
			>
				{kinds.map(checkbox)}
				<hr className="my-1 flex-shrink-0" />
				{filter ? (
					<input
						type="text"
						className="form-control form-control-sm mb-1 flex-shrink-0"
						placeholder="Find a school"
						aria-label="Find a school"
						value={search}
						onChange={(event) => setSearch(event.target.value)}
					/>
				) : null}
				{shownTeams.map(checkbox)}
			</div>
		</div>
	);
};

// The "Auto-Save Replays" setting: the pro box (saveReplaysTids), and with
// the college level on, the college box beside it (collegeSaveReplaysTids).
const SaveReplaysTeams = ({
	disabled,
	value,
	onChange,
	collegeValue,
	onCollegeChange,
	nationalName,
	secondName,
}: {
	disabled: boolean;
	value: string;
	onChange: (value: string) => void;
	collegeValue: string | undefined;
	onCollegeChange: (value: string) => void;
	nationalName: string | undefined;
	secondName: string | undefined;
}) => {
	const { collegeLevel, schoolInfoCache, teamInfoCache } = useLocal([
		"collegeLevel",
		"schoolInfoCache",
		"teamInfoCache",
	]);

	const teams = orderBy(
		teamInfoCache
			.map((t, tid) => ({ tid, ...t }))
			.filter((t) => t && !t.disabled),
		["region", "name", "tid"],
	).map((t) => ({ tid: t.tid, label: `${t.region} ${t.name}` }));

	const showCollege = collegeLevel && schoolInfoCache.length > 0;

	const proBox = (
		<ReplaysBox
			disabled={disabled}
			heading={showCollege ? "Pro" : undefined}
			idPrefix="saveReplays"
			kinds={[
				{ tid: SAVE_REPLAYS_ALL_PLAYOFFS, label: "All playoff games" },
				{ tid: SAVE_REPLAYS_ALL_STAR, label: "All-Star Game" },
				{
					tid: SAVE_REPLAYS_DRAMATIC,
					label: "Feats & game winners",
					title: FEATS_TITLE,
				},
			]}
			teams={teams}
			value={value}
			onChange={onChange}
		/>
	);

	if (!showCollege) {
		return proBox;
	}

	const schools = orderBy(
		schoolInfoCache.map((s, sid) => ({ tid: SCHOOL_TID_OFFSET + sid, ...s })),
		["region", "name", "tid"],
	).map((s) => ({ tid: s.tid, label: `${s.region} ${s.name}` }));

	const secondKind =
		secondName && secondName.trim() !== ""
			? [{ tid: COLLEGE_SAVE_REPLAYS_SECOND, label: secondName }]
			: [];

	return (
		<div className="d-flex gap-2">
			{proBox}
			<ReplaysBox
				disabled={disabled}
				filter
				heading="College"
				idPrefix="collegeSaveReplays"
				kinds={[
					{
						tid: COLLEGE_SAVE_REPLAYS_CONF_TOURNEYS,
						label: "Conference tournaments",
					},
					{
						tid: COLLEGE_SAVE_REPLAYS_NATIONAL,
						label: nationalName || "National Tournament",
					},
					...secondKind,
					{ tid: COLLEGE_SAVE_REPLAYS_EVENTS, label: "Events" },
					{
						tid: COLLEGE_SAVE_REPLAYS_DRAMATIC,
						label: "Feats & game winners",
						title: FEATS_TITLE,
					},
				]}
				teams={schools}
				value={collegeValue ?? "[]"}
				onChange={onCollegeChange}
			/>
		</div>
	);
};

export default SaveReplaysTeams;
