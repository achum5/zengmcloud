import clsx from "clsx";
import { useEffect, useState } from "react";
import type {
	TradeMoodInfo,
	TradeMoodNumbers,
	TradeMoodPlayer,
} from "../../common/tradeMood.ts";
import { useLocal } from "../util/local.ts";
import {
	TRADE_MOOD_THRESHOLD,
	TRADE_MOOD_WEIGHTS,
} from "../../common/tradeMood.ts";
import { helpers } from "../util/helpers.ts";
import { toWorker } from "../util/toWorker.ts";
import { Modal } from "./Modal.tsx";
import { TradeMoodHelp } from "./TradeMoodHelp.tsx";

// The trades part of a team's players' mood on the trade screens: the blended
// total of players traded away, where the trade on screen takes it, and a
// breakdown of every player behind it.

const fmt = (x: number) => x.toFixed(2);

const fmtHit = (x: number) => (x < 0 ? `−${(-x).toFixed(2)}` : "None");

const overClass = (x: number) =>
	clsx({ "text-danger": x > TRADE_MOOD_THRESHOLD });

// Icon-sized arrow, as the trade summary's
const Arrow = () => (
	<svg
		xmlns="http://www.w3.org/2000/svg"
		width="14"
		height="14"
		fill="currentColor"
		viewBox="0 0 16 16"
		style={{ marginBottom: 1 }}
	>
		<path
			fillRule="evenodd"
			d="M1 8a.5.5 0 0 1 .5-.5h11.793l-3.147-3.146a.5.5 0 0 1 .708-.708l4 4a.5.5 0 0 1 0 .708l-4 4a.5.5 0 0 1-.708-.708L13.293 8.5H1.5A.5.5 0 0 1 1 8z"
		/>
	</svg>
);

export const TradeMoodValue = ({ mood }: { mood: TradeMoodNumbers }) => {
	return (
		<>
			<span className={overClass(mood.before)}>{fmt(mood.before)}</span>
			{mood.after !== mood.before ? (
				<>
					{" "}
					<Arrow />{" "}
					<span className={overClass(mood.after)}>{fmt(mood.after)}</span>
				</>
			) : null}
		</>
	);
};

const SEASON_LABELS = ["This season", "Last season", "2 seasons ago"];

// One row per season (and the trade on screen). Tapping it lists its players.
const SeasonRows = ({
	label,
	players,
	points,
	weight,
}: {
	label: string;
	players: TradeMoodPlayer[];
	points: number;
	weight: number;
}) => {
	const { challengeNoRatings, teamInfoCache } = useLocal([
		"challengeNoRatings",
		"teamInfoCache",
	]);
	const [open, setOpen] = useState(false);
	const count = players.length;

	const name = (
		<>
			<b>{label}</b>
			{count > 0 ? (
				<span className="text-body-secondary ms-2">
					{count} {helpers.plural("player", count)}
				</span>
			) : null}
		</>
	);

	return (
		<>
			<tr>
				<td>
					{count > 0 ? (
						<button
							type="button"
							className="btn btn-link p-0 border-0 text-reset text-decoration-none text-start w-100"
							aria-expanded={open}
							onClick={() => {
								setOpen(!open);
							}}
						>
							{name}
							<span
								className={clsx(
									"glyphicon ms-2 small text-body-secondary",
									open ? "glyphicon-menu-down" : "glyphicon-menu-right",
								)}
							/>
						</button>
					) : (
						name
					)}
				</td>
				<td className="text-end">
					<b>{fmt(points)}</b>
				</td>
			</tr>
			{open
				? players.map((p, i) => {
						const abbrev =
							p.toTid !== undefined
								? teamInfoCache[p.toTid]?.abbrev
								: undefined;
						const details = [
							p.pos,
							!challengeNoRatings && p.ovr !== undefined
								? `${p.ovr} ovr`
								: undefined,
							abbrev ? `to ${abbrev}` : undefined,
						].filter(Boolean);
						return (
							<tr key={i} className="small">
								<td className="ps-3">
									<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
									{details.length > 0 ? (
										<span className="text-body-secondary ms-2">
											{details.join(", ")}
										</span>
									) : null}
								</td>
								<td
									className="text-end"
									title={
										p.estimated
											? "Estimated, he was traded before this was tracked for each player"
											: undefined
									}
								>
									{p.value === undefined ? null : fmt(p.value * weight)}
								</td>
							</tr>
						);
					})
				: null}
		</>
	);
};

// How full the total is, up to where the penalty starts: what is there now,
// what the trade on screen adds, and in red whatever is over.
const PointsBar = ({
	mood,
	threshold,
}: {
	mood: TradeMoodNumbers;
	threshold: number;
}) => {
	const { after, before } = mood;
	const scale = Math.max(threshold, after);
	const now = Math.min(before, threshold);
	const added = Math.min(after, threshold) - now;
	const over = Math.max(after - threshold, 0);
	return (
		<div className="progress my-1" style={{ height: 10 }} aria-hidden>
			{(
				[
					["bg-secondary", now],
					["bg-warning", added],
					["bg-danger", over],
				] as const
			).map(([className, amount]) => (
				<div
					key={className}
					className={clsx("progress-bar", className)}
					style={{ width: `${(100 * amount) / scale}%` }}
				/>
			))}
		</div>
	);
};

const Breakdown = ({ info }: { info: TradeMoodInfo }) => {
	// How many seasons from now to look at
	const [ahead, setAhead] = useState(0);
	const mood = info.years[ahead]!;
	const weightNow = info.charged ? TRADE_MOOD_WEIGHTS[ahead]! : 0;
	const penalty = mood.hitBefore < 0 || mood.hitAfter < 0;

	return (
		<>
			<div className="d-flex align-items-center justify-content-between gap-2">
				<div className="fs-5">
					{penalty ? (
						<>
							Mood penalty:{" "}
							{mood.hitAfter !== mood.hitBefore ? (
								<>
									{fmtHit(mood.hitBefore)} <Arrow />{" "}
								</>
							) : null}
							<b className={mood.hitAfter < 0 ? "text-danger" : undefined}>
								{fmtHit(mood.hitAfter)}
							</b>
						</>
					) : (
						<b className="text-success">No mood penalty</b>
					)}
				</div>
				<select
					className="form-select form-select-sm w-auto flex-shrink-0"
					aria-label="Season"
					title="Later seasons are if no other players are traded away"
					value={ahead}
					onChange={(event) => {
						setAhead(Number(event.target.value));
					}}
				>
					{info.years.map((year, i) => (
						<option key={year.season} value={i}>
							{year.season}
						</option>
					))}
				</select>
			</div>
			<PointsBar mood={mood} threshold={info.threshold} />
			<div className="d-flex justify-content-between mb-3">
				<div>
					<b>
						<TradeMoodValue mood={mood} />
					</b>{" "}
					points
				</div>
				<div className="text-body-secondary">
					Penalty starts above {info.threshold}
				</div>
			</div>
			<table className="table table-sm mb-0">
				<thead>
					<tr>
						<th>Traded away</th>
						<th className="text-end">Points</th>
					</tr>
				</thead>
				<tbody>
					{info.adding.length > 0 ? (
						<SeasonRows
							label="This trade"
							players={info.addingPlayers ?? []}
							points={
								info.adding.reduce((sum, entry) => sum + entry.value, 0) *
								weightNow
							}
							weight={weightNow}
						/>
					) : null}
					{info.seasons?.map((row, i) => {
						const weight = TRADE_MOOD_WEIGHTS[mood.season - row.season];
						if (weight === undefined) {
							// Forgotten by then
							return null;
						}
						return (
							<SeasonRows
								key={row.season}
								label={
									ahead === 0 && SEASON_LABELS[i]
										? SEASON_LABELS[i]
										: `${row.season} season`
								}
								players={row.players}
								points={row.total * weight}
								weight={weight}
							/>
						);
					})}
				</tbody>
			</table>
		</>
	);
};

const numbersOf = (key: string) =>
	key === "" ? [] : key.split(",").map(Number);

const TradeMoodModal = ({
	onHide,
	pids,
	tid,
	toTids,
}: {
	onHide: () => void;
	pids: number[];
	tid: number;
	// Who each of them would go to
	toTids?: number[];
}) => {
	const [info, setInfo] = useState<TradeMoodInfo | undefined>();
	const pidsKey = pids.join(",");
	const toTidsKey = toTids?.join(",") ?? "";

	useEffect(() => {
		let cancelled = false;
		(async () => {
			const result = await toWorker("main", "getTradeMood", {
				breakdown: true,
				pids: numbersOf(pidsKey),
				tid,
				toTids: numbersOf(toTidsKey),
			});
			if (!cancelled) {
				setInfo(result);
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [pidsKey, tid, toTidsKey]);

	return (
		<Modal show onHide={onHide} scrollable>
			<Modal.Header closeButton>
				<Modal.Title>
					Players traded away
					{info ? <TradeMoodHelp info={info} /> : null}
				</Modal.Title>
			</Modal.Header>
			<Modal.Body>{info ? <Breakdown info={info} /> : "Loading..."}</Modal.Body>
		</Modal>
	);
};

export const TradeMoodButton = ({
	className = "ms-1",
	pids,
	tid,
	toTids,
}: {
	className?: string;
	pids: number[];
	tid: number;
	// Who each of them would go to
	toTids?: number[];
}) => {
	const [show, setShow] = useState(false);
	return (
		<>
			<button
				type="button"
				className={clsx("icon-button glyphicon glyphicon-th-list", className)}
				title="Players traded away, by season"
				aria-label="Players traded away, by season"
				onClick={() => {
					setShow(true);
				}}
			/>
			{show ? (
				<TradeMoodModal
					onHide={() => {
						setShow(false);
					}}
					pids={pids}
					tid={tid}
					toTids={toTids}
				/>
			) : null}
		</>
	);
};

// "Traded away: 3.41 -> 4.12" and the breakdown button. Pass mood when the
// worker already worked it out (trade summaries); else it is fetched.
export const TradeMoodLine = ({
	className,
	compact,
	mood,
	pids,
	tid,
	toTids,
}: {
	className?: string;
	// Small, unlabeled, never wider than the room it is given
	compact?: boolean;
	mood?: TradeMoodNumbers;
	pids: number[];
	tid: number;
	// Who each of them would go to
	toTids?: number[];
}) => {
	const [fetched, setFetched] = useState<TradeMoodNumbers | undefined>();
	const pidsKey = pids.join(",");

	useEffect(() => {
		if (mood) {
			return;
		}
		let cancelled = false;
		(async () => {
			const result = await toWorker("main", "getTradeMood", {
				pids: numbersOf(pidsKey),
				tid,
			});
			if (!cancelled) {
				setFetched(result);
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [mood, pidsKey, tid]);

	const shown = mood ?? fetched;
	if (!shown) {
		return null;
	}

	if (compact) {
		// No label, the button first: small enough to sit beside a total
		return (
			<div
				className={clsx("d-flex align-items-center", className)}
				title={`Traded away (mood hit above ${TRADE_MOOD_THRESHOLD})`}
			>
				<TradeMoodButton
					className="me-1 flex-shrink-0"
					pids={pids}
					tid={tid}
					toTids={toTids}
				/>
				<TradeMoodValue mood={shown} />
			</div>
		);
	}

	return (
		<div className={className}>
			Traded away: <TradeMoodValue mood={shown} />
			<TradeMoodButton pids={pids} tid={tid} toTids={toTids} />
		</div>
	);
};
