import { useEffect, useRef, useState } from "react";
import { readInvite } from "../../common/leagueInvite.ts";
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

const relativeTime = (ts: number): string => {
	if (!ts) {
		return "just now";
	}
	const secs = Math.max(0, Math.round((Date.now() - ts) / 1000));
	if (secs < 60) {
		return `${secs}s ago`;
	}
	const mins = Math.round(secs / 60);
	if (mins < 60) {
		return `${mins}m ago`;
	}
	const hours = Math.round(mins / 60);
	if (hours < 24) {
		return `${hours}h ago`;
	}
	return `${Math.round(hours / 24)}d ago`;
};

// The technical side of an online league, behind Advanced on its Multiplayer
// page (OnlineLeague.tsx).
export const MultiplayerAdvanced = () => {
	const {
		lid,
		mpSyncActive,
		mpSyncIsHost,
		mpSyncServer,
		mpSyncHostName,
		mpSyncReady,
		mpSyncReconnecting,
		mpSyncUpload,
	} = useLocal([
		"lid",
		"mpSyncActive",
		"mpSyncIsHost",
		"mpSyncServer",
		"mpSyncHostName",
		"mpSyncReady",
		"mpSyncReconnecting",
		"mpSyncUpload",
	]);

	const [code, setCode] = useState("");
	const [isHost, setIsHost] = useState(false);
	const logCopied = useRef(false);
	const [, setLogCopiedTick] = useState(0);
	const [status, setStatus] = useState<Status>("disconnected");
	const [error, setError] = useState<string | undefined>();
	const [claimingSimAuthority, setClaimingSimAuthority] = useState(false);

	const [teams, setTeams] = useState<
		{ tid: number; region: string; name: string }[]
	>([]);
	const [userTid, setUserTid] = useState<number | undefined>();
	const [multiTeamMode, setMultiTeamMode] = useState(true);

	// Sync activity log + manual recovery.
	const [activity, setActivity] = useState<SyncActivityItem[]>([]);
	const [activityLoading, setActivityLoading] = useState(false);
	const [resyncing, setResyncing] = useState(false);
	const [resyncResult, setResyncResult] = useState<string | undefined>();

	// A day simmed on this device that never reached the room. Reported first, so
	// the size of the repair is on screen before anything is published.
	const [unsynced, setUnsynced] = useState<any>();
	const [unsyncedBusy, setUnsyncedBusy] = useState(false);
	const [unsyncedResult, setUnsyncedResult] = useState<string | undefined>();
	const [repairBusy, setRepairBusy] = useState(false);
	const [repairResult, setRepairResult] = useState<string | undefined>();

	// The same repair with the day named by hand, for a room that never recorded
	// a position of its own and so cannot be compared against.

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
				setUserTid(syncTeams.userTid);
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
		setUserTid(tid);
	};

	const refreshActivity = async () => {
		setActivityLoading(true);
		try {
			const result = await toWorker("main", "getSyncActivity", undefined);
			setActivity(result.items);
		} catch {
			// Best-effort; leave whatever we had.
		} finally {
			setActivityLoading(false);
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

	// Naming the day by hand, for a room that never stamped a position of its own
	// and so cannot be compared against.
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
			// (The stored room first, so a reconnect between tries sees it gone.)
			if (typeof lid === "number") {
				clearStoredSync(lid);
			}
			await toWorker("main", "disconnectSharedLeague", undefined);
			setStatus("disconnected");
			await toWorker("main", "deleteSyncRoom", room);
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

			await toWorker("main", "connectSharedLeague", {
				code: innerCode,
				isHost,
				// Typed by the user on this page - an explicit join, allowed to bind
				// this league file to the room.
				explicit: true,
				firebaseConfig: config,
				commissionerKey,
			});
			setCode(innerCode);
			setStoredSync(lid, {
				code: innerCode,
				isHost,
				firebaseConfig: config,
				commissionerKey,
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

	const claimSimAuthority = async () => {
		setClaimingSimAuthority(true);
		try {
			await toWorker("main", "claimSyncAuthority", undefined);
		} finally {
			setClaimingSimAuthority(false);
		}
	};

	// Source of truth is the reactive worker state (mpSyncActive), NOT the local
	// one-shot `status` fetched on mount - otherwise an auto-reconnect that lands
	// AFTER the page mounted leaves it stuck showing "Not connected" while the
	// device is really connected (and the header dot is green). `status` is kept
	// only for the transient "connecting…" while a manual Connect is in flight.
	const connected = mpSyncActive || status === "connected";

	return (
		<>
			{multiTeamMode ? (
				<div className="mb-3" style={{ maxWidth: 500 }}>
					<label className="form-label" htmlFor="sync-team">
						Your team on this device
					</label>
					<select
						id="sync-team"
						className="form-select"
						value={userTid ?? ""}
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
				<div className="mb-3" style={{ maxWidth: 500 }}>
					<div className="d-flex flex-wrap gap-3">
						<div>
							<div className="text-body-secondary small">Room</div>
							<div className="fw-bold">{code}</div>
						</div>
						<div>
							<div className="text-body-secondary small">Simming</div>
							<div className="fw-bold">
								{mpSyncIsHost && !mpSyncServer
									? "You"
									: (mpSyncHostName ?? "Nobody")}
							</div>
						</div>
					</div>
				</div>
			) : (
				<div style={{ maxWidth: 500 }}>
					<div className="mb-3">
						<label className="form-label" htmlFor="sync-code">
							Join a room with this league file
						</label>
						<input
							id="sync-code"
							type="text"
							className="form-control"
							placeholder="Room code"
							value={code}
							disabled={status === "connecting"}
							onChange={(event) => setCode(event.target.value)}
						/>
					</div>

					<div className="form-check mb-3">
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

			<div className="d-flex gap-2 mb-3">
				{connected ? (
					<button className="btn btn-danger" onClick={disconnect}>
						Disconnect
					</button>
				) : (
					<button
						className="btn btn-primary"
						disabled={status === "connecting" || code.trim() === ""}
						onClick={connect}
					>
						{status === "connecting" ? "Connecting…" : "Join room"}
					</button>
				)}
			</div>

			<div className="card" style={{ maxWidth: 500 }}>
				<div className="card-body">
					<h3 className="card-title h5">Status</h3>
					{connected ? (
						<>
							<p
								className={`${
									mpSyncReady ? "text-success" : "text-danger"
								} mb-2`}
							>
								<span
									aria-hidden
									style={{
										backgroundColor: mpSyncReady
											? "var(--bs-success)"
											: "var(--bs-danger)",
										borderRadius: "50%",
										display: "inline-block",
										height: 10,
										marginRight: 6,
										width: 10,
									}}
								/>
								{mpSyncReconnecting && !mpSyncReady ? (
									<>
										Reconnecting to <b>{code.trim()}</b>…
									</>
								) : (
									<>
										{mpSyncReady ? "Ready" : "Not ready"} for cloud upload to{" "}
										<b>{code.trim()}</b>.
									</>
								)}
							</p>
							<div className="d-flex align-items-center gap-2 flex-wrap">
								<span>
									{mpSyncIsHost && !mpSyncServer ? (
										<span
											className={
												mpSyncReady ? "text-success" : "text-body-secondary"
											}
										>
											<b>You're in charge of simming</b>
										</span>
									) : mpSyncHostName ? (
										<span className="text-body-secondary">
											<b>{mpSyncHostName}</b> is in charge of simming
										</span>
									) : (
										<span className="text-body-secondary">
											Nobody simming yet
										</span>
									)}
								</span>
								{!mpSyncIsHost && !mpSyncServer ? (
									<button
										className="btn btn-primary btn-sm"
										disabled={claimingSimAuthority}
										onClick={claimSimAuthority}
									>
										{claimingSimAuthority ? "Switching…" : "Sim here"}
									</button>
								) : null}
							</div>
							{mpSyncUpload && mpSyncUpload.total > 1 ? (
								<div className="mt-3">
									<div className="d-flex justify-content-between small mb-1">
										<span>☁ Uploading to the cloud — keep the app open</span>
										<span className="text-body-secondary">
											{mpSyncUpload.done}/{mpSyncUpload.total}
										</span>
									</div>
									<div className="progress" style={{ height: 6 }}>
										<div
											className="progress-bar bg-info"
											style={{
												width: `${Math.round((mpSyncUpload.done / mpSyncUpload.total) * 100)}%`,
											}}
										/>
									</div>
								</div>
							) : null}
						</>
					) : status === "connecting" ? (
						<p className="mb-0">Connecting…</p>
					) : mpSyncReconnecting ? (
						<p className="text-body-secondary mb-0">
							Reconnecting to the league… simming is paused until you're back
							online.
						</p>
					) : (
						<p className="text-body-secondary mb-0">Not connected.</p>
					)}
					{error ? (
						<div className="alert alert-danger mt-3 mb-0">{error}</div>
					) : null}
				</div>
			</div>

			{connected ? (
				<div className="card mt-3" style={{ maxWidth: 500 }}>
					<div className="card-body">
						<div className="d-flex align-items-center justify-content-between mb-2">
							<h3 className="card-title h5 mb-0">Sync activity</h3>
							<button
								className="btn btn-link btn-sm p-0"
								disabled={activityLoading}
								onClick={() => void refreshActivity()}
							>
								{activityLoading ? "Refreshing…" : "Refresh"}
							</button>
						</div>

						<button
							className="btn btn-warning btn-sm mb-3"
							disabled={resyncing}
							onClick={() => void forceResync()}
						>
							{resyncing ? "Resyncing…" : "Force full resync"}
						</button>

						<button
							className="btn btn-light-bordered btn-sm mb-3 ms-2"
							disabled={unsyncedBusy}
							onClick={() => void checkUnsynced()}
						>
							{unsyncedBusy ? "Checking…" : "Check for unsent days"}
						</button>

						{unsynced?.kind === "found" ? (
							<div className="alert alert-warning py-2">
								<div>
									This device has played day {unsynced.days.join(", ")} of{" "}
									{unsynced.season} and the room is still on day{" "}
									{unsynced.roomDay}. Sending {unsynced.games} game
									{unsynced.games === 1 ? "" : "s"} ({unsynced.records}{" "}
									records).
								</div>
								<button
									className="btn btn-warning btn-sm mt-2"
									disabled={unsyncedBusy}
									onClick={() => void doPushUnsynced()}
								>
									{unsyncedBusy ? "Sending…" : "Send to the room"}
								</button>
							</div>
						) : null}
						{unsynced?.kind === "none" ? (
							<p className="text-body-secondary small">{unsynced.reason}</p>
						) : null}
						{unsyncedResult ? <p className="small">{unsyncedResult}</p> : null}

						<label
							className={`btn btn-light-bordered btn-sm mb-3 ms-2${repairBusy ? " disabled" : ""}`}
						>
							{repairBusy ? "Applying…" : "Apply repair file"}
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
						{repairResult ? <p className="small">{repairResult}</p> : null}

						<button
							className="btn btn-light-bordered btn-sm mb-3 ms-2"
							onClick={async () => {
								const text = await buildSyncLogCapture();
								try {
									await navigator.clipboard.writeText(text);
									logCopied.current = true;
									setLogCopiedTick((t) => t + 1);
									setTimeout(() => {
										logCopied.current = false;
										setLogCopiedTick((t) => t + 1);
									}, 2000);
								} catch {
									window.prompt("Copy the sync logs:", text);
								}
							}}
						>
							{logCopied.current ? "Copied!" : "Copy sync logs"}
						</button>

						{resyncResult ? (
							<div className="alert alert-info py-2 mb-3">{resyncResult}</div>
						) : null}

						{activity.length === 0 ? (
							<p className="text-body-secondary mb-0">
								{activityLoading ? "Loading…" : "No changes in the log yet."}
							</p>
						) : (
							<ul className="list-group list-group-flush">
								{activity.map((item) => (
									<li
										key={item.key}
										className="list-group-item px-0 d-flex align-items-center gap-2"
									>
										<span
											title={
												item.caughtUp ? "Applied here" : "Not caught up yet"
											}
											style={{ fontSize: "1.1em" }}
										>
											{item.caughtUp ? "✅" : "⏳"}
										</span>
										<span className="flex-grow-1">
											{prettyAction(item.action)}
											{item.mine ? (
												<span className="badge text-bg-secondary ms-2">
													you
												</span>
											) : null}
											{item.at ? (
												<span className="text-body-secondary d-block small">
													{relativeTime(item.at)}
												</span>
											) : null}
										</span>
									</li>
								))}
							</ul>
						)}
					</div>
				</div>
			) : null}

			{connected && code.trim() !== "" && !mpSyncServer ? (
				<div className="card mt-3" style={{ maxWidth: 500 }}>
					<div className="card-body">
						<h3 className="card-title h5">Cloud data</h3>
						<button
							className="btn btn-danger"
							disabled={adminBusy}
							onClick={() => void deleteCloudData(code.trim())}
						>
							{adminBusy ? "Deleting…" : "Delete this league's cloud data"}
						</button>
						{adminMsg ? (
							<div className="alert alert-info py-2 mt-3 mb-0">{adminMsg}</div>
						) : null}
					</div>
				</div>
			) : null}
			{/* Outside the connected-only card on purpose: a connect that FAILS is
			    exactly when someone needs the logs, and that is the one moment that
			    card is not on screen. */}
			<div className="form-check mt-3" style={{ maxWidth: 500 }}>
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
		</>
	);
};
