import { useState, type ReactNode } from "react";
import { useLocal } from "../../util/local.ts";
import { orderBy } from "../../../common/utils.ts";
import { SCHOOL_TID_OFFSET } from "../../../common/college.ts";

// One box of Save Old Box Scores or Auto-Save Replays (Pro, College): the
// kinds of game picked whole, then every team, each with its own past
// seasons beside it.

export type KeepOption = {
	id: string;
	label: string;
	title?: string;
	// A number in the row's label (Top [10] prospects' games): the label is
	// split around it.
	count?: {
		before: string;
		after: string;
		value: string;
		onChange: (value: string) => void;
	};
};

// Picked: "all", or "your" for a kind kept only for the user's team (BBGM's
// "Your team", from before the boxes).
export type KeepPick = "all" | "your" | undefined;

export const SEASONS_INPUT_WIDTH = 44;

const KeepGamesBox = ({
	disabled,
	filter,
	heading,
	idPrefix,
	kinds,
	teams,
	pickOf,
	onToggle,
	seasons,
	onSeasons,
	seasonsTitle,
	seasonsPlaceholder,
	onSelectAll,
	onClear,
	clearDisabled,
	action,
}: {
	disabled: boolean;
	filter?: boolean;
	heading?: string;
	idPrefix: string;
	kinds: KeepOption[];
	teams: KeepOption[];
	pickOf: (id: string) => KeepPick;
	onToggle: (id: string) => void;
	seasons: Record<string, string>;
	onSeasons: (id: string, value: string) => void;
	seasonsTitle: string;
	seasonsPlaceholder?: string;
	onSelectAll: () => void;
	onClear: () => void;
	clearDisabled: boolean;
	// A button on the heading's line, or beside Clear without one
	// (Auto-Save Replays' Match box scores).
	action?: ReactNode;
}) => {
	const [search, setSearch] = useState("");

	const words = search.toLowerCase().split(" ").filter(Boolean);
	const shownTeams =
		words.length === 0
			? teams
			: teams.filter((t) =>
					words.every((word) => t.label.toLowerCase().includes(word)),
				);

	const row = (option: KeepOption): ReactNode => {
		const pick = pickOf(option.id);
		const inputId = `${idPrefix}-${option.id}`;
		return (
			<div
				key={option.id}
				className="d-flex align-items-center gap-2 flex-shrink-0"
			>
				<div className="form-check mb-0 flex-grow-1" style={{ minWidth: 0 }}>
					<input
						className="form-check-input"
						type="checkbox"
						id={inputId}
						disabled={disabled}
						checked={pick !== undefined}
						onChange={() => onToggle(option.id)}
					/>
					{option.count ? (
						<>
							<label
								className="form-check-label"
								htmlFor={inputId}
								title={option.title}
							>
								{option.count.before}
							</label>{" "}
							<input
								type="text"
								inputMode="numeric"
								className="form-control form-control-sm d-inline-block text-center px-1"
								style={{ width: SEASONS_INPUT_WIDTH }}
								aria-label={option.label}
								disabled={disabled}
								value={option.count.value}
								onChange={(event) => option.count!.onChange(event.target.value)}
							/>{" "}
							<label className="form-check-label" htmlFor={inputId}>
								{option.count.after}
							</label>
						</>
					) : (
						<label
							className="form-check-label"
							htmlFor={inputId}
							title={option.title}
						>
							{option.label}
							{pick === "your" ? " (your team)" : null}
						</label>
					)}
				</div>
				<input
					type="text"
					inputMode="numeric"
					className="form-control form-control-sm flex-shrink-0 text-center px-1"
					style={{
						width: SEASONS_INPUT_WIDTH,
						visibility: pick === undefined ? "hidden" : undefined,
					}}
					aria-label={`${option.label}: past seasons`}
					aria-hidden={pick === undefined}
					tabIndex={pick === undefined ? -1 : undefined}
					disabled={disabled}
					placeholder={seasonsPlaceholder}
					value={seasons[option.id] ?? ""}
					onChange={(event) => onSeasons(option.id, event.target.value)}
				/>
			</div>
		);
	};

	return (
		<div style={{ flex: "1 1 0", minWidth: 0, maxWidth: 420 }}>
			{heading ? (
				<div className="d-flex align-items-center gap-2 mb-1">
					<span className="fw-bold">{heading}</span>
					{action ? <span className="ms-auto">{action}</span> : null}
				</div>
			) : null}
			<div className="d-flex gap-2 mb-2 align-items-end">
				<button
					type="button"
					className="btn btn-secondary btn-sm"
					disabled={disabled}
					onClick={onSelectAll}
				>
					Select all
				</button>
				<button
					type="button"
					className="btn btn-secondary btn-sm"
					disabled={disabled || clearDisabled}
					onClick={onClear}
				>
					Clear
				</button>
				{heading ? null : action}
				<span
					className="ms-auto small text-body-secondary text-center"
					style={{ width: SEASONS_INPUT_WIDTH + 18 }}
					title={seasonsTitle}
				>
					Seasons
				</span>
			</div>
			<div
				className="d-flex flex-column gap-1 border rounded p-2"
				style={{ maxHeight: 260, overflowY: "auto" }}
			>
				{kinds.map(row)}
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
				{shownTeams.map(row)}
			</div>
		</div>
	);
};

export default KeepGamesBox;

// Pro | College side by side, one under the other on a phone.
export const KeepGamesBoxes = ({ children }: { children: ReactNode }) => (
	<div className="d-flex flex-column flex-sm-row gap-3 gap-sm-2">
		{children}
	</div>
);

// The league's teams and, with the college level on, its schools, by name.
export const useKeepTeams = () => {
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

	const schools = showCollege
		? orderBy(
				schoolInfoCache.map((s, sid) => ({
					tid: SCHOOL_TID_OFFSET + sid,
					...s,
				})),
				["region", "name", "tid"],
			).map((s) => ({ tid: s.tid, label: `${s.region} ${s.name}` }))
		: [];

	return { teams, schools, showCollege };
};
