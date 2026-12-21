import clsx from "clsx";
import { Fragment, useEffect, useState } from "react";
import type {
	TradeMoodInfo,
	TradeMoodNumbers,
	TradeMoodPlayer,
} from "../../common/tradeMood.ts";
import { useLocal } from "../util/local.ts";
import { TRADE_MOOD_THRESHOLD } from "../../common/tradeMood.ts";
import { helpers } from "../util/helpers.ts";
import { toWorker } from "../util/toWorker.ts";
import { Modal } from "./Modal.tsx";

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

const SeasonRow = ({
	label,
	value,
	formula,
}: {
	label: string;
	value: number;
	formula: string;
}) => (
	<tr className="table-active">
		<th colSpan={3}>
			{label} <span className="fw-normal text-body-secondary">{formula}</span>
		</th>
		<th className="text-end">{fmt(value)}</th>
	</tr>
);

const PlayerRow = ({
	challengeNoRatings,
	p,
}: {
	challengeNoRatings: boolean;
	p: TradeMoodPlayer;
}) => {
	const { teamInfoCache } = useLocal(["teamInfoCache"]);
	return (
		<tr>
			<td className="text-truncate">
				<a href={helpers.leagueUrl(["player", p.pid])}>{p.name}</a>
				{p.pos ? (
					<span className="text-body-secondary ms-1">{p.pos}</span>
				) : null}
			</td>
			<td className="text-end">
				{!challengeNoRatings && p.ovr !== undefined ? p.ovr : null}
			</td>
			<td>{p.toTid !== undefined ? teamInfoCache[p.toTid]?.abbrev : null}</td>
			<td className="text-end">
				{p.value === undefined ? (
					<span className="text-body-secondary">-</span>
				) : p.estimated ? (
					<span
						className="fst-italic"
						title="Traded before players were itemized: his share of that season's total, by his worth then"
					>
						{fmt(p.value)}
					</span>
				) : (
					fmt(p.value)
				)}
			</td>
		</tr>
	);
};

const Breakdown = ({ info }: { info: TradeMoodInfo }) => {
	const { challengeNoRatings } = useLocal(["challengeNoRatings"]);
	const added = info.adding.reduce((sum, entry) => sum + entry.value, 0);
	const weightNow = info.seasons?.[0]?.weight ?? 0;
	const trading = info.adding.length > 0;
	const loyal = (hit: number) =>
		info.factorLoyal === undefined ? 0 : (hit * info.factorLoyal) / info.factor;

	return (
		<>
			<div className="d-flex flex-wrap column-gap-3 mb-2">
				<div>
					Total{" "}
					<b>
						<TradeMoodValue mood={info} />
					</b>{" "}
					<span className="text-body-secondary">
						(mood hit above {fmt(info.threshold)})
					</span>
				</div>
				<div>
					Mood hit {fmtHit(info.hitBefore)}
					{trading ? (
						<>
							{" "}
							<Arrow /> {fmtHit(info.hitAfter)}
						</>
					) : null}
					{info.factorLoyal !== undefined ? (
						<span className="text-body-secondary">
							{" "}
							(loyal {fmtHit(loyal(info.hitBefore))}
							{trading ? (
								<>
									{" "}
									<Arrow /> {fmtHit(loyal(info.hitAfter))}
								</>
							) : null}
							)
						</span>
					) : null}
				</div>
			</div>
			<table
				className="table table-sm small mb-0"
				style={{ tableLayout: "fixed" }}
			>
				<thead>
					<tr>
						<th>Player</th>
						<th className="text-end" style={{ width: 40 }}>
							{challengeNoRatings ? null : "Ovr"}
						</th>
						<th style={{ width: 48 }} title="Traded to">
							To
						</th>
						<th
							className="text-end"
							style={{ width: 52 }}
							title="What he added to that season's total"
						>
							Adds
						</th>
					</tr>
				</thead>
				<tbody>
					{trading ? (
						<>
							<SeasonRow
								label="This trade"
								value={info.charged ? added * weightNow : 0}
								formula={`${fmt(info.charged ? added : 0)} × ${weightNow}`}
							/>
							{info.addingPlayers?.map((p) => (
								<PlayerRow
									key={p.pid}
									challengeNoRatings={challengeNoRatings}
									p={p}
								/>
							))}
						</>
					) : null}
					{info.seasons?.map((row) => (
						<Fragment key={row.season}>
							<SeasonRow
								label={String(row.season)}
								value={row.total * row.weight}
								formula={`${fmt(row.total)} × ${row.weight}`}
							/>
							{row.players.map((p, i) => (
								<PlayerRow
									key={i}
									challengeNoRatings={challengeNoRatings}
									p={p}
								/>
							))}
						</Fragment>
					))}
				</tbody>
			</table>
		</>
	);
};

const TradeMoodModal = ({
	onHide,
	pids,
	tid,
	toTid,
}: {
	onHide: () => void;
	pids: number[];
	tid: number;
	toTid?: number;
}) => {
	const [info, setInfo] = useState<TradeMoodInfo | undefined>();
	const pidsKey = pids.join(",");

	useEffect(() => {
		let cancelled = false;
		(async () => {
			const result = await toWorker("main", "getTradeMood", {
				breakdown: true,
				pids: pidsKey === "" ? [] : pidsKey.split(",").map(Number),
				tid,
				toTid,
			});
			if (!cancelled) {
				setInfo(result);
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [pidsKey, tid, toTid]);

	return (
		<Modal show onHide={onHide} scrollable>
			<Modal.Header closeButton>
				<Modal.Title>Players traded away</Modal.Title>
			</Modal.Header>
			<Modal.Body>{info ? <Breakdown info={info} /> : "Loading..."}</Modal.Body>
		</Modal>
	);
};

export const TradeMoodButton = ({
	className = "ms-1",
	pids,
	tid,
	toTid,
}: {
	className?: string;
	pids: number[];
	tid: number;
	toTid?: number;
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
					toTid={toTid}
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
	toTid,
}: {
	className?: string;
	// Small, unlabeled, never wider than the room it is given
	compact?: boolean;
	mood?: TradeMoodNumbers;
	pids: number[];
	tid: number;
	toTid?: number;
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
				pids: pidsKey === "" ? [] : pidsKey.split(",").map(Number),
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
					toTid={toTid}
				/>
				<TradeMoodValue mood={shown} />
			</div>
		);
	}

	return (
		<div className={className}>
			Traded away: <TradeMoodValue mood={shown} />
			<TradeMoodButton pids={pids} tid={tid} toTid={toTid} />
		</div>
	);
};
