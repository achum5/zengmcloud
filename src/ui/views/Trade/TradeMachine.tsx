import { useState } from "react";
import { helpers } from "../../util/helpers.ts";
import { toWorker } from "../../util/toWorker.ts";
import { useLocal } from "../../util/local.ts";
import type { View } from "../../../common/types.ts";
import { SafeHtml } from "../../components/SafeHtml.tsx";
import { ActionButton } from "../../components/ActionButton.tsx";
import { OvrChange, OvrChangeHelp } from "./Summary.tsx";

type Machine = NonNullable<View<"trade">["tradeMachine"]>;
type Pieces = NonNullable<Machine["theirBlock"]>;

const sameIds = (a: number[], b: number[]) =>
	a.length === b.length && a.every((id) => b.includes(id));

const formatDv = (dv: number) => {
	const rounded = Math.round(dv * 10) / 10;
	return rounded > 0
		? `+${rounded.toFixed(1)}`
		: rounded === 0
			? "0.0"
			: rounded.toFixed(1);
};

const PieceList = ({ pieces }: { pieces: Pieces }) => {
	if (pieces.players.length === 0 && pieces.picks.length === 0) {
		return <span className="text-body-secondary">nothing</span>;
	}
	const items = [
		...pieces.players.map((p) => (
			<a key={`p${p.pid}`} href={helpers.leagueUrl(["player", p.pid])}>
				{p.name}
			</a>
		)),
		...pieces.picks.map((dp) => (
			<SafeHtml key={`d${dp.dpid}`} dirty={dp.desc} />
		)),
	];
	return (
		<>
			{items.map((item, i) => (
				<span key={i}>
					{i > 0 ? ", " : null}
					{item}
				</span>
			))}
		</>
	);
};

type Busy = "offer" | "takeBack" | "find" | "approve" | "withdraw" | null;

// Trade with a league mate's team in a shared league: each GM offers pieces of
// theirs, and the machine finds the even deal from both offers, made once both
// GMs approve it (core/sync/tradeMachine.ts).
export const TradeMachine = ({
	otherTid,
	tradeMachine,
	userDpids,
	userPids,
}: {
	otherTid: number;
	tradeMachine: Machine;
	userDpids: number[];
	userPids: number[];
}) => {
	const { challengeNoRatings, hideTeamRatings, teamInfoCache } = useLocal([
		"challengeNoRatings",
		"hideTeamRatings",
		"teamInfoCache",
	]);
	const [busy, setBusy] = useState<Busy>(null);
	const [message, setMessage] = useState<{ text: string; ok: boolean } | null>(
		null,
	);

	const abbrev = teamInfoCache[otherTid]?.abbrev ?? "";
	const { deal, myBlock, noDeal, theirBlock } = tradeMachine;

	const run = async (kind: Busy, fn: () => Promise<void>) => {
		setBusy(kind);
		setMessage(null);
		try {
			await fn();
		} finally {
			setBusy(null);
		}
	};

	const offer = (pids: number[], dpids: number[], kind: Busy) =>
		run(kind, async () => {
			await toWorker("main", "tradeMachineSetBlock", {
				otherTid,
				pids,
				dpids,
			});
		});

	const numChecked = userPids.length + userDpids.length;
	const offerUpToDate =
		myBlock !== undefined &&
		sameIds(myBlock.pids, userPids) &&
		sameIds(myBlock.dpids, userDpids);

	const findButton = (label: string) => (
		<ActionButton
			className="btn-sm"
			processing={busy === "find"}
			disabled={busy !== null}
			onClick={() =>
				run("find", async () => {
					await toWorker("main", "tradeMachineFind", otherTid);
				})
			}
			variant="light-bordered"
		>
			{label}
		</ActionButton>
	);

	return (
		<div className="border rounded p-2 mb-3">
			<h3 className="mb-2">Trade machine</h3>

			<div className="d-flex flex-wrap align-items-center column-gap-2 row-gap-1 mb-1">
				<div>
					<span className="fw-bold">You offer:</span>{" "}
					{myBlock ? (
						<PieceList pieces={myBlock} />
					) : (
						<span className="text-body-secondary">nothing</span>
					)}
				</div>
				{!offerUpToDate && (numChecked > 0 || !myBlock) ? (
					<ActionButton
						className="btn-sm"
						processing={busy === "offer"}
						disabled={busy !== null || numChecked === 0}
						onClick={() => offer(userPids, userDpids, "offer")}
						variant="primary"
					>
						{myBlock ? "Offer checked instead" : "Offer checked pieces"}
					</ActionButton>
				) : null}
				{myBlock ? (
					<ActionButton
						className="btn-sm"
						processing={busy === "takeBack"}
						disabled={busy !== null}
						onClick={() => offer([], [], "takeBack")}
						variant="light-bordered"
					>
						Take back
					</ActionButton>
				) : null}
			</div>

			<div className="mb-1">
				<span className="fw-bold">{abbrev} offers:</span>{" "}
				{theirBlock ? (
					<PieceList pieces={theirBlock} />
				) : (
					<span className="text-body-secondary">nothing yet</span>
				)}
			</div>

			{deal ? (
				<div className="mt-2 pt-2 border-top">
					<div className="fw-bold">Even deal</div>
					<div>
						You give: <PieceList pieces={deal.give} />
					</div>
					<div>
						You get: <PieceList pieces={deal.get} />
					</div>
					<div className="d-flex flex-wrap column-gap-3 text-body-secondary">
						<span title="BBGM trade value, each team's own view">
							Value: you {formatDv(deal.dvMine)}, {abbrev}{" "}
							{formatDv(deal.dvTheirs)}
						</span>
						{!challengeNoRatings ? (
							<>
								<span>
									Your ovr{hideTeamRatings ? " change" : ""}:{" "}
									<OvrChange before={deal.ovrMine[0]} after={deal.ovrMine[1]} />
								</span>
								<span>
									{abbrev} ovr{hideTeamRatings ? " change" : ""}:{" "}
									<OvrChange
										before={deal.ovrTheirs[0]}
										after={deal.ovrTheirs[1]}
									/>{" "}
									<OvrChangeHelp />
								</span>
							</>
						) : null}
					</div>
					{deal.warning ? (
						<div className="text-danger">{deal.warning}</div>
					) : null}
					<div className="d-flex flex-wrap align-items-center gap-2 mt-2">
						{deal.approvedByMe ? (
							<>
								<span className="fw-bold">Waiting on {abbrev}</span>
								<ActionButton
									className="btn-sm"
									processing={busy === "withdraw"}
									disabled={busy !== null}
									onClick={() =>
										run("withdraw", async () => {
											await toWorker("main", "tradeMachineWithdraw", otherTid);
										})
									}
									variant="light-bordered"
								>
									Take back approval
								</ActionButton>
							</>
						) : (
							<>
								{deal.approvedByThem ? (
									<span className="fw-bold text-success">
										{abbrev} approved
									</span>
								) : null}
								<ActionButton
									className="btn-sm"
									processing={busy === "approve"}
									disabled={busy !== null || !!deal.warning}
									onClick={() =>
										run("approve", async () => {
											const result = await toWorker(
												"main",
												"tradeMachineApprove",
												{ otherTid, hash: deal.hash },
											);
											if (
												result &&
												result.status !== "waiting" &&
												result.message
											) {
												setMessage({
													text: result.message,
													ok: result.status === "done",
												});
											}
										})
									}
									variant="primary"
								>
									{deal.approvedByThem ? "Approve trade" : "Approve"}
								</ActionButton>
							</>
						)}
						{findButton("Find again")}
					</div>
				</div>
			) : noDeal ? (
				<div className="d-flex flex-wrap align-items-center gap-2 mt-2 pt-2 border-top">
					<span>No even deal from these offers.</span>
					{findButton("Find again")}
				</div>
			) : myBlock && theirBlock ? (
				<div className="mt-2">{findButton("Find deal")}</div>
			) : null}

			{message ? (
				<div
					className={`alert ${message.ok ? "alert-success" : "alert-danger"} mt-2 mb-0 py-2`}
				>
					{message.text}
				</div>
			) : null}
		</div>
	);
};
