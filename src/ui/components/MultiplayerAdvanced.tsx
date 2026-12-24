import { useEffect, useState } from "react";
import { newKey, readInvite } from "../../common/leagueInvite.ts";
import { relativeTime } from "../util/relativeTime.ts";
import { useLocal } from "../util/local.ts";
import { confirm } from "../util/confirm.tsx";
import { toWorker } from "../util/toWorker.ts";
import { buildSyncLogCapture } from "../util/syncDebugStore.ts";
import {
	clearStoredSync,
	getStoredSync,
	setStoredSync,
} from "../util/autoReconnectSync.ts";
import {
	setSyncDebugEnabled,
	syncDebugEnabled,
} from "../util/syncDebugStore.ts";
import { ActionButton } from "./ActionButton.tsx";
import { DeviceSaves } from "./LeagueSaves.tsx";
import { ProgressBarText } from "./ProgressBarText.tsx";

type Status = "disconnected" | "connecting" | "connected";

type SyncActivityItem = {
	key: string;
	action: string;
	ts: number;
	at?: number;
	records: number;
	mine: boolean;
	caughtUp: boolean;
	attrs: string[];
};

// "main.signFreeAgent" → "Signing", "playMenu.day" → "Simmed a day", etc. Falls
// back to the raw action name so nothing is ever hidden.
const prettyAction = (action: string): string => {
	const map: Record<string, string> = {
		"playMenu.day": "Simmed a day",
		"playMenu.week": "Simmed a week",
		"playMenu.month": "Simmed a month",
		"playMenu.untilPlayoffs": "Simmed to playoffs",
		"playMenu.throughPlayoffs": "Simmed through playoffs",
		"playMenu.untilConfTourneys": "Simmed to conference tournaments",
		"playMenu.untilNationalTourney": "Simmed to the national tournament",
		"playMenu.throughNationalTourney": "Simmed through the national tournament",
		"playMenu.untilDraft": "Simmed to draft",
		"playMenu.untilFreeAgency": "Simmed to free agency",
		"playMenu.untilRegularSeason": "Simmed to regular season",
		"main.signFreeAgent": "Signed a free agent",
		"main.proposeTrade": "Trade",
		"main.reSign": "Re-signed a player",
		"main.draftUser": "Draft pick",
		"main.setNote": "Edited a note",
		"server.rewind": "Rewound the league",
		"main.fileTeamSeasonRecaps": "Filed team recaps",
		"main.filePlayerSeasonRecaps": "Filed player recaps",
	};
	if (map[action]) {
		return map[action];
	}
	const short = action.includes(".")
		? action.slice(action.indexOf(".") + 1)
		: action;
	return short.replace(/([A-Z])/g, " $1").replace(/^./, (c) => c.toUpperCase());
};

// The technical side of an online league, behind Advanced on its Multiplayer
// page (OnlineLeague.tsx).
export const MultiplayerAdvanced = () => {
	const {
		lid,
		mpCommissioner,
		mpOnlyWatches,
		mpPart,
		mpSyncActive,
		mpSyncIsHost,
		mpSyncServer,
		mpSyncHostName,
		mpSyncReady,
		mpSyncReconnecting,
		mpSyncUpload,
		userTid,
	} = useLocal([
		"lid",
		"mpCommissioner",
		"mpOnlyWatches",
		"mpPart",
		"mpSyncActive",
		"mpSyncIsHost",
		"mpSyncServer",
		"mpSyncHostName",
		"mpSyncReady",
		"mpSyncReconnecting",
		"mpSyncUpload",
		"userTid",
	]);

	const [code, setCode] = useState("");
	const [isHost, setIsHost] = useState(false);
	const [logCopied, setLogCopied] = useState(false);
	const [status, setStatus] = useState<Status>("disconnected");
	const [error, setError] = useState<string | undefined>();

	const [teams, setTeams] = useState<
		{ tid: number; region: string; name: string }[]
	>([]);
	const [multiTeamMode, setMultiTeamMode] = useState(true);

	// Sync activity log + manual recovery.
	const [activity, setActivity] = useState<SyncActivityItem[]>([]);
	const [resyncing, setResyncing] = useState(false);
	const [resyncResult, setResyncResult] = useState<string | undefined>();

	// A day simmed on this device that never reached the room. Reported first, so
	// the size of the repair is on screen before anything is published.
	const [unsynced, setUnsynced] = useState<any>();
	const [unsyncedBusy, setUnsyncedBusy] = useState(false);
	const [unsyncedResult, setUnsyncedResult] = useState<string | undefined>();
	const [repairBusy, setRepairBusy] = useState(false);
	const [repairResult, setRepairResult] = useState<string | undefined>();

	const [syncDebug, setSyncDebug] = useState(syncDebugEnabled());
	const [adminBusy, setAdminBusy] = useState(false);
	const [adminMsg, setAdminMsg] = useState<string | undefined>();

	// On mount, reflect whatever the worker's sync engine is currently doing
	// (it may already be connected from an auto-reconnect after refresh), and
	// load the multi-team-mode teams for the team picker.
	//
	// The room this league is in comes from this device's own record of it,
	// straight away - not only once the worker answers. While a reconnect is
	// under way the worker can be slow to, and a page that waited on it showed
	// a league in a room as one that had never been in one: no room, no name,
	// no team, "Not connected". Each answer is used as it comes, one lost
	// costs only itself, and it all runs again as the connection comes or goes.
	useEffect(() => {
		if (typeof lid === "number" && !mpSyncActive) {
			const stored = getStoredSync(lid);
			if (stored) {
				setCode((current) => current || stored.code);
				setIsHost(stored.isHost);
			}
		}
	}, [lid, mpSyncActive]);
	useEffect(() => {
		let cancelled = false;
		void (async () => {
			const syncTeams = await toWorker("main", "getSyncTeams", undefined);
			if (!cancelled && syncTeams) {
				setTeams(syncTeams.teams);
				setMultiTeamMode(syncTeams.multiTeamMode);
			}
		})().catch(() => {});
		void (async () => {
			const workerStatus = await toWorker("main", "getSyncStatus", undefined);
			if (cancelled || !workerStatus?.connected) {
				return;
			}
			setCode(workerStatus.code ?? "");
			setIsHost(!!workerStatus.isHost);
			setStatus("connected");
			// Re-assert the shared sync state from the engine, in case this UI's
			// local state drifted (e.g. a reset that fired after connect) and is
			// showing a stale "nobody simming" / unlocked Play menu.
			void toWorker("main", "refreshSyncUIState", undefined);
		})().catch(() => {});
		return () => {
			cancelled = true;
		};
	}, [lid, mpSyncActive]);

	const switchTeam = async (tid: number) => {
		// Device-local team pick (userTid never syncs). Uses the dedicated,
		// non-sim-authority-locked call so a league-mate can switch even while
		// someone else is in charge of simming - updateGameAttributes would be
		// blocked for them.
		await toWorker("main", "setUserTidLocal", tid);
	};

	const refreshActivity = async () => {
		try {
			const result = await toWorker("main", "getSyncActivity", undefined);
			setActivity(result.items);
		} catch {
			// Best-effort; leave whatever we had.
		}
	};

	const checkUnsynced = async () => {
		setUnsyncedBusy(true);
		setUnsyncedResult(undefined);
		try {
			setUnsynced(await toWorker("main", "reportUnsyncedDays", undefined));
		} catch (error) {
			setUnsyncedResult((error as Error).message ?? String(error));
		} finally {
			setUnsyncedBusy(false);
		}
	};

	const doPushUnsynced = async () => {
		setUnsyncedBusy(true);
		setUnsyncedResult(undefined);
		try {
			const out: any = await toWorker("main", "pushUnsyncedDays", undefined);
			if (out?.published) {
				setUnsyncedResult(
					out.outcome === "confirmed"
						? `Sent. ${out.report.games} game${out.report.games === 1 ? "" : "s"} from day ${out.report.days.join(", ")} are now in the room.`
						: `Queued. The room will have it as soon as the connection allows.`,
				);
				setUnsynced(undefined);
			} else {
				setUnsyncedResult(out?.report?.reason ?? "Nothing to send.");
			}
		} catch (error) {
			setUnsyncedResult((error as Error).message ?? String(error));
		} finally {
			setUnsyncedBusy(false);
		}
	};

	const applyRepairFile = async (file: File) => {
		setRepairBusy(true);
		setRepairResult(undefined);
		try {
			const out = await toWorker("main", "applySyncRepair", await file.text());
			setRepairResult(
				out.outcome === "confirmed"
					? `Repair applied (${out.records} records). Everyone gets it on their next sync.`
					: `Repair applied here (${out.records} records). It goes up as soon as the connection allows.`,
			);
		} catch (error) {
			setRepairResult((error as Error).message ?? String(error));
		} finally {
			setRepairBusy(false);
		}
	};

	const forceResync = async () => {
		setResyncResult(undefined);
		setResyncing(true);
		try {
			const { total, applied, incomplete, failed } = await toWorker(
				"main",
				"resyncSharedLeague",
				undefined,
			);
			if (incomplete > 0 || failed) {
				setResyncResult(
					`Re-applied ${applied} of ${total} changes, but couldn't fully catch up${
						incomplete > 0
							? ` (${incomplete} change is missing part of its data in the cloud)`
							: ""
					}. The reliable fix is to re-share the league file: export it from the device that's simming and import it here.`,
				);
			} else {
				setResyncResult(
					`Re-applied ${applied} of ${total} change${total === 1 ? "" : "s"}. Your file is up to date.`,
				);
			}
			await refreshActivity();
		} catch (error_) {
			setResyncResult((error_ as Error).message ?? String(error_));
		} finally {
			setResyncing(false);
		}
	};

	// Load the activity log once we're connected (and whenever simming changes
	// hands, a cheap signal that something happened).
	useEffect(() => {
		if (status === "connected") {
			void refreshActivity();
		}
	}, [status, mpSyncIsHost, mpSyncHostName]);

	// Clear this league's cloud data: every document the room accumulated, then
	// the room itself. Scoped to the room this device is actually in - there is
	// no way to reach anyone else's, and no listing of them to reach into (see
	// the note at the top of firestore.rules).
	const deleteCloudData = async (room: string) => {
		const proceed = await confirm(
			`Delete all cloud data for "${room}"? Everyone keeps their own local copy of the league, but the shared room is gone for good.`,
			{ okText: "Delete cloud data" },
		);
		if (!proceed) {
			return;
		}
		setAdminBusy(true);
		setAdminMsg(undefined);
		try {
			if (mpSyncServer) {
				await toWorker("main", "endLeagueOnServer", room);
			}
			// (The stored room first, so a reconnect between tries sees it gone.)
			if (typeof lid === "number") {
				clearStoredSync(lid);
			}
			await toWorker("main", "disconnectSharedLeague", undefined);
			setStatus("disconnected");
			if (!mpSyncServer) {
				await toWorker("main", "deleteSyncRoom", room);
			}
			setAdminMsg(`Deleted the cloud data for "${room}".`);
		} catch (error) {
			setAdminMsg((error as Error).message ?? String(error));
		} finally {
			setAdminBusy(false);
		}
	};

	const connect = async () => {
		if (typeof lid !== "number") {
			return;
		}
		setError(undefined);
		setStatus("connecting");
		try {
			// (A code, an invite or the league's whole link.)
			const invite = readInvite(code);
			if (!invite) {
				throw new Error("That isn't a league's code.");
			}
			const { code: innerCode, config, commissionerKey } = invite;
			const deviceKey = invite.deviceKey ?? newKey();

			await toWorker("main", "connectSharedLeague", {
				code: innerCode,
				isHost,
				// Typed by the user on this page - an explicit join, allowed to bind
				// this league file to the room.
				explicit: true,
				firebaseConfig: config,
				keys: { commissioner: commissionerKey, device: deviceKey },
			});
			setCode(innerCode);
			setStoredSync(lid, {
				code: innerCode,
				isHost,
				firebaseConfig: config,
				commissionerKey,
				deviceKey,
			});
			setStatus("connected");
		} catch (error_) {
			setError((error_ as Error).message ?? String(error_));
			setStatus("disconnected");
		}
	};

	const disconnect = async () => {
		// (The stored room first, so a reconnect between tries sees it gone.)
		if (typeof lid === "number") {
			clearStoredSync(lid);
		}
		await toWorker("main", "disconnectSharedLeague", undefined);
		setStatus("disconnected");
	};

	// Source of truth is the reactive worker state (mpSyncActive), NOT the local
	// one-shot `status` fetched on mount - otherwise an auto-reconnect that lands
	// AFTER the page mounted leaves it stuck showing "Not connected" while the
	// device is really connected (and the header dot is green). `status` is kept
	// only for the transient "connecting…" while a manual Connect is in flight.
	const connected = mpSyncActive || status === "connected";

	// (A viewer's is only for looking at.)
	const isViewer = mpOnlyWatches && !mpPart?.team;

	return (
		<div style={{ maxWidth: 500 }}>
			{multiTeamMode && (!mpSyncServer || mpCommissioner || isViewer) ? (
				<div className="mb-3">
					<label className="form-label" htmlFor="sync-team">
						{isViewer ? "Team" : "Your team"} on this device
					</label>
					<select
						id="sync-team"
						className="form-select"
						value={userTid}
						onChange={(event) => {
							void switchTeam(Number.parseInt(event.target.value));
						}}
					>
						{teams.map((t) => (
							<option key={t.tid} value={t.tid}>
								{t.region} {t.name}
							</option>
						))}
					</select>
				</div>
			) : null}

			{connected ? (
				<div className="mb-3">
					<div className="form-label">Room</div>
					<div className="d-flex flex-wrap align-items-center gap-2">
						<b>{code.trim()}</b>
						<span className={mpSyncReady ? "text-success" : "text-danger"}>
							{mpSyncReady
								? "Connected"
								: mpSyncReconnecting
									? "Reconnecting..."
									: "Not ready"}
						</span>
						<button className="btn btn-secondary" onClick={disconnect}>
							Disconnect
						</button>
					</div>
					{mpSyncUpload && mpSyncUpload.total > 1 ? (
						<div className="mt-2">
							<ProgressBarText
								text="Uploading..."
								percent={Math.round(
									(mpSyncUpload.done / mpSyncUpload.total) * 100,
								)}
							/>
						</div>
					) : null}
				</div>
			) : (
				<div className="mb-3">
					<label className="form-label" htmlFor="sync-code">
						Join a room with this league file
					</label>
					<div className="input-group">
						<input
							id="sync-code"
							type="text"
							className={`form-control${error === undefined ? "" : " is-invalid"}`}
							placeholder="Room code"
							value={code}
							disabled={status === "connecting"}
							onChange={(event) => {
								setCode(event.target.value);
								setError(undefined);
							}}
						/>
						<ActionButton
							disabled={code.trim() === ""}
							processing={status === "connecting"}
							processingText="Connecting"
							onClick={connect}
						>
							Join
						</ActionButton>
					</div>
					{error === undefined ? null : (
						<div className="text-danger mt-1">{error}</div>
					)}
					<div className="form-check mt-2">
						<input
							id="sync-host"
							type="checkbox"
							className="form-check-input"
							checked={isHost}
							disabled={status === "connecting"}
							onChange={(event) => setIsHost(event.target.checked)}
						/>
						<label className="form-check-label" htmlFor="sync-host">
							Sim here on connect
						</label>
					</div>
				</div>
			)}

			<DeviceSaves />

			<div className="d-flex flex-wrap gap-2 mb-3">
				{connected ? (
					<>
						<button
							className="btn btn-light-bordered"
							disabled={resyncing}
							onClick={() => void forceResync()}
						>
							{resyncing ? "Resyncing..." : "Force full resync"}
						</button>
					</>
				) : null}
				{connected && !mpSyncServer ? (
					<>
						<button
							className="btn btn-light-bordered"
							disabled={unsyncedBusy}
							onClick={() => void checkUnsynced()}
						>
							{unsyncedBusy ? "Checking..." : "Check for unsent days"}
						</button>
						<label
							className={`btn btn-light-bordered${repairBusy ? " disabled" : ""}`}
						>
							{repairBusy ? "Applying..." : "Apply repair file"}
							<input
								type="file"
								accept=".json,application/json"
								className="d-none"
								disabled={repairBusy}
								onChange={(event) => {
									const file = event.target.files?.[0];
									event.target.value = "";
									if (file) {
										void applyRepairFile(file);
									}
								}}
							/>
						</label>
					</>
				) : null}
				{/* (Not only once connected: a connect that FAILS is exactly when
				    someone needs the logs.) */}
				<button
					className="btn btn-light-bordered"
					onClick={async () => {
						const text = await buildSyncLogCapture();
						try {
							await navigator.clipboard.writeText(text);
							setLogCopied(true);
							setTimeout(() => {
								setLogCopied(false);
							}, 2000);
						} catch {
							window.prompt("Copy the sync logs:", text);
						}
					}}
				>
					{logCopied ? "Copied!" : "Copy sync logs"}
				</button>
				{connected &&
				code.trim() !== "" &&
				(!mpSyncServer || mpPart?.level === "commissioner") ? (
					<button
						className="btn btn-danger"
						disabled={adminBusy}
						onClick={() => void deleteCloudData(code.trim())}
					>
						{adminBusy ? "Deleting..." : "Delete cloud data"}
					</button>
				) : null}
			</div>

			{unsynced?.kind === "found" ? (
				<div className="mb-3">
					<p>
						This device has played day {unsynced.days.join(", ")} of{" "}
						{unsynced.season} and the room is still on day {unsynced.roomDay}.
						Sending {unsynced.games} game{unsynced.games === 1 ? "" : "s"} (
						{unsynced.records} records).
					</p>
					<button
						className="btn btn-primary"
						disabled={unsyncedBusy}
						onClick={() => void doPushUnsynced()}
					>
						{unsyncedBusy ? "Sending..." : "Send to the room"}
					</button>
				</div>
			) : null}
			{[
				unsynced?.kind === "none" ? unsynced.reason : undefined,
				unsyncedResult,
				repairResult,
				resyncResult,
				adminMsg,
			].map((text, i) => (text ? <p key={i}>{text}</p> : null))}

			<div className="form-check mb-3">
				<input
					type="checkbox"
					className="form-check-input"
					id="sync-debug-toggle"
					checked={syncDebug}
					onChange={(event) => {
						setSyncDebugEnabled(event.target.checked);
						setSyncDebug(event.target.checked);
					}}
				/>
				<label
					className="form-check-label"
					htmlFor="sync-debug-toggle"
					title="Show a live log panel at the bottom of the screen"
				>
					Show debug logs on screen
				</label>
			</div>

			{connected && activity.length > 0 ? (
				<table className="table table-striped table-borderless table-sm">
					<thead>
						<tr>
							<th>Sync activity</th>
							<th />
						</tr>
					</thead>
					<tbody>
						{activity.map((item) => (
							<tr
								key={item.key}
								className={item.mine ? "table-info" : undefined}
							>
								<td>{prettyAction(item.action)}</td>
								<td className="text-end text-body-secondary">
									{!item.caughtUp
										? "Not here yet"
										: item.at
											? relativeTime(new Date(item.at))
											: null}
								</td>
							</tr>
						))}
					</tbody>
				</table>
			) : null}
		</div>
	);
};
