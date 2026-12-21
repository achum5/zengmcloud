import clsx from "clsx";
import { Fragment, useEffect, useState } from "react";
import type {
	TradeMoodInfo,
	TradeMoodNumbers,
} from "../../common/tradeMood.ts";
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

const PlayerLink = ({ pid, name }: { pid: number; name: string }) => (
	<a href={helpers.leagueUrl(["player", pid])}>{name}</a>
);

const Breakdown = ({ info }: { info: TradeMoodInfo }) => {
	const added = info.adding.reduce((sum, entry) => sum + entry.value, 0);
	const weightNow = info.seasons?.[0]?.weight ?? 0;

	return (
		<>
			<table className="table table-sm mb-3">
				<tbody>
					<tr>
						<td>Now</td>
						<td className={clsx("text-end", overClass(info.before))}>
							{fmt(info.before)}
						</td>
					</tr>
					{info.adding.length > 0 ? (
						<tr>
							<td>After this trade</td>
							<td className={clsx("text-end", overClass(info.after))}>
								{fmt(info.after)}
							</td>
						</tr>
					) : null}
					<tr>
						<td>Mood hit starts above</td>
						<td className="text-end">{fmt(info.threshold)}</td>
					</tr>
					<tr>
						<td>Mood hit, every player</td>
						<td className="text-end">
							{fmtHit(info.hitBefore)}
							{info.adding.length > 0 ? (
								<>
									{" "}
									<Arrow /> {fmtHit(info.hitAfter)}
								</>
							) : null}
						</td>
					</tr>
					{info.factorLoyal !== undefined ? (
						<tr>
							<td>Mood hit, loyal players</td>
							<td className="text-end">
								{fmtHit((info.hitBefore * info.factorLoyal) / info.factor)}
								{info.adding.length > 0 ? (
									<>
										{" "}
										<Arrow />{" "}
										{fmtHit((info.hitAfter * info.factorLoyal) / info.factor)}
									</>
								) : null}
							</td>
						</tr>
					) : null}
				</tbody>
			</table>

			{info.adding.length > 0 ? (
				<table className="table table-sm mb-3">
					<thead>
						<tr>
							<th>This trade</th>
							<th className="text-end">
								{info.charged
									? `${fmt(added)} × ${weightNow} = ${fmt(added * weightNow)}`
									: "0.00"}
							</th>
						</tr>
					</thead>
					<tbody>
						{info.adding.map((entry) => (
							<tr key={entry.pid}>
								<td>
									<PlayerLink pid={entry.pid} name={entry.name} />
								</td>
								<td className="text-end">{fmt(entry.value)}</td>
							</tr>
						))}
					</tbody>
				</table>
			) : null}

			{info.seasons?.map((row) => (
				<table key={row.season} className="table table-sm mb-3">
					<thead>
						<tr>
							<th>{row.season}</th>
							<th className="text-end">
								{fmt(row.total)} × {row.weight} = {fmt(row.total * row.weight)}
							</th>
						</tr>
					</thead>
					<tbody>
						{row.players.map((entry, i) => (
							<tr key={i}>
								<td>
									<PlayerLink pid={entry.pid} name={entry.name} />
								</td>
								<td className="text-end">{fmt(entry.value)}</td>
							</tr>
						))}
						{row.earlierValue > 0.005 ? (
							<tr>
								<td>
									{row.earlier.length > 0 ? (
										row.earlier.map((entry, i) => (
											<Fragment key={i}>
												{i > 0 ? ", " : null}
												<PlayerLink pid={entry.pid} name={entry.name} />
											</Fragment>
										))
									) : (
										<span className="text-body-secondary">Earlier trades</span>
									)}
									<div className="text-body-secondary small">
										Before players were itemized
									</div>
								</td>
								<td className="text-end">{fmt(row.earlierValue)}</td>
							</tr>
						) : null}
						{row.players.length === 0 && row.earlierValue <= 0.005 ? (
							<tr>
								<td className="text-body-secondary" colSpan={2}>
									Nobody
								</td>
							</tr>
						) : null}
					</tbody>
				</table>
			))}
		</>
	);
};

const TradeMoodModal = ({
	onHide,
	pids,
	tid,
}: {
	onHide: () => void;
	pids: number[];
	tid: number;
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
			});
			if (!cancelled) {
				setInfo(result);
			}
		})();
		return () => {
			cancelled = true;
		};
	}, [pidsKey, tid]);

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
	pids,
	tid,
}: {
	pids: number[];
	tid: number;
}) => {
	const [show, setShow] = useState(false);
	return (
		<>
			<button
				type="button"
				className="icon-button glyphicon glyphicon-th-list ms-1"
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
				/>
			) : null}
		</>
	);
};

// "Traded away: 3.41 -> 4.12" and the breakdown button. Pass mood when the
// worker already worked it out (trade summaries); else it is fetched.
export const TradeMoodLine = ({
	className,
	mood,
	pids,
	tid,
}: {
	className?: string;
	mood?: TradeMoodNumbers;
	pids: number[];
	tid: number;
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

	return (
		<div className={className}>
			Traded away: <TradeMoodValue mood={shown} />
			<TradeMoodButton pids={pids} tid={tid} />
		</div>
	);
};
