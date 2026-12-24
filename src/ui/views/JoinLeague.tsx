import clsx from "clsx";
import { useEffect, useEffectEvent, useState } from "react";
import { GAME_NAME } from "../../common/constants.ts";
import { readInvite, type LeagueInvite } from "../../common/leagueInvite.ts";
import type { LeagueAtDoor } from "../../common/onlineLeague.ts";
import { choice } from "../../common/random.ts";
import { orderBy } from "../../common/utils.ts";
import { ActionButton } from "../components/ActionButton.tsx";
import {
	JoinLinkHelp,
	JoinPasswordHelp,
	JoinTeamHelp,
} from "../components/MultiplayerHelp.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import {
	getStoredSync,
	keyToJoinWith,
	setStoredSync,
} from "../util/autoReconnectSync.ts";
import { confirm } from "../util/confirm.tsx";
import { useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { showNotification } from "../util/showNotification.ts";
import { toWorker } from "../util/toWorker.ts";

// With nothing to download yet, how often it's looked for.
const LOOK_AGAIN_MS = 5_000;

// The league behind a link when it's on this device already: its link opens it.
const findHere = async (code: string) => {
	const leagues = await toWorker("main", "getLeagues", undefined);
	return leagues.find(({ lid }) => getStoredSync(lid)?.code === code);
};

const PasteLink = ({
	onInvite,
}: {
	onInvite: (invite: LeagueInvite) => void;
}) => {
	const [text, setText] = useState("");
	const [wrong, setWrong] = useState(false);

	return (
		<form
			onSubmit={(event) => {
				event.preventDefault();
				const invite = readInvite(text);
				if (invite) {
					onInvite(invite);
				} else {
					setWrong(true);
				}
			}}
		>
			<label className="form-label" htmlFor="join-link">
				League link
			</label>
			<JoinLinkHelp />
			<div className="input-group">
				<input
					id="join-link"
					className={clsx("form-control", { "is-invalid": wrong })}
					type="text"
					autoCapitalize="off"
					autoComplete="off"
					spellCheck={false}
					value={text}
					onChange={(event) => {
						setText(event.target.value);
						setWrong(false);
					}}
				/>
				<button
					className="btn btn-primary"
					type="submit"
					disabled={text.trim() === ""}
				>
					Join
				</button>
			</div>
			{wrong ? (
				<div className="text-danger mt-1">Invalid league link.</div>
			) : null}
			<div className="form-text">
				Ask a friend for this. It's under Tools &gt; Multiplayer in their
				league.
			</div>
		</form>
	);
};

type Door = NonNullable<Awaited<ReturnType<typeof lookIn>>>;
const lookIn = ({ code, config }: LeagueInvite, ask: boolean) =>
	toWorker("main", "lookInLeague", { code, config, ask });

const useMyName = () => {
	const [name, setName] = useState("");
	useEffect(() => {
		void (async () => {
			const { stored } = await toWorker("main", "getSyncDeviceName", undefined);
			setName((before) => before || stored);
		})();
	}, []);
	return [name, setName] as const;
};

const NameField = ({
	name,
	setName,
	disabled,
}: {
	name: string;
	setName: (name: string) => void;
	disabled: boolean;
}) => (
	<div className="mb-3">
		<label className="form-label" htmlFor="join-name">
			Your name
		</label>
		<input
			id="join-name"
			className="form-control"
			type="text"
			maxLength={40}
			autoComplete="nickname"
			required
			disabled={disabled}
			value={name}
			onChange={(event) => {
				setName(event.target.value);
			}}
		/>
	</div>
);

const JoinButton = ({ joining }: { joining: boolean }) => {
	const { mpDownloading } = useLocal(["mpDownloading"]);
	return (
		<div className="text-center">
			<ActionButton
				size="lg"
				type="submit"
				processing={joining}
				processingText="Downloading"
				progress={Math.round(100 * (mpDownloading ?? 0))}
			>
				Join League
			</ActionButton>
		</div>
	);
};

const sayFailed = (error: Error) => {
	showNotification({ type: "error", text: error.message, persistent: true });
};

// A league with a server is everybody's to watch, and a password makes them
// more than that. (So does a link from before there were passwords.)
const JoinServerForm = ({ invite }: { invite: LeagueInvite }) => {
	const [name, setName] = useMyName();
	const [password, setPassword] = useState("");
	const [wrong, setWrong] = useState<string>();
	const [joining, setJoining] = useState(false);

	const join = async () => {
		setJoining(true);
		setWrong(undefined);
		try {
			await toWorker("main", "setSyncDeviceName", name.trim());
			const { code, config, commissionerKey } = invite;
			const deviceKey = invite.deviceKey ?? keyToJoinWith(code);
			const joined = await toWorker("main", "joinServerLeague", {
				code,
				config,
				name: name.trim(),
				password: password.trim() || undefined,
				deviceKey,
				commissionerKey,
				knownKey: invite.deviceKey !== undefined,
			});
			if ("why" in joined) {
				setWrong(joined.why);
				setJoining(false);
				return;
			}
			const { lid, viewer } = joined;
			setStoredSync(lid, {
				code,
				isHost: false,
				pendingJoin: true,
				firebaseConfig: config,
				commissionerKey,
				deviceKey,
			});
			// (Where a viewer sees how to become more than that.)
			await realtimeUpdate([], `/l/${lid}${viewer ? "/multiplayer" : ""}`);
		} catch (error) {
			sayFailed(error);
			setJoining(false);
		}
	};

	return (
		<form
			onSubmit={async (event) => {
				event.preventDefault();
				await join();
			}}
		>
			<NameField name={name} setName={setName} disabled={joining} />
			{invite.deviceKey ? null : (
				<div className="mb-3">
					<label className="form-label" htmlFor="join-password">
						Password
					</label>
					<JoinPasswordHelp />
					<input
						id="join-password"
						className={clsx("form-control", { "is-invalid": wrong })}
						type="text"
						autoCapitalize="characters"
						autoComplete="off"
						spellCheck={false}
						disabled={joining}
						value={password}
						onChange={(event) => {
							setPassword(event.target.value);
							setWrong(undefined);
						}}
					/>
					{wrong ? <div className="text-danger mt-1">{wrong}</div> : null}
					<div className="form-text">Leave this empty to join as a viewer.</div>
				</div>
			)}
			<JoinButton joining={joining} />
		</form>
	);
};

const JoinForm = ({
	invite: { code, config },
	about,
	gms,
	onTaken,
}: {
	invite: LeagueInvite;
	about: NonNullable<LeagueAtDoor["about"]>;
	gms: LeagueAtDoor["gms"];
	onTaken: () => void;
}) => {
	const [name, setName] = useMyName();
	const [tid, setTid] = useState<number>();
	const [joining, setJoining] = useState(false);

	const teams = orderBy(about.teams, ["region", "name"]);
	const gmOf = (tid: number) => gms[tid]?.name || undefined;
	const free = teams.filter((t) => !gmOf(t.tid));
	const taken = teams.filter((t) => gmOf(t.tid));

	const team = teams.find((t) => t.tid === tid);
	const gm = team && gmOf(team.tid);

	const join = async () => {
		if (!team) {
			return;
		}
		if (gm) {
			const itsMe = await confirm(`${gm} runs the ${team.name}. Is that you?`, {
				okText: "That's me",
			});
			if (!itsMe) {
				return;
			}
		}
		setJoining(true);
		try {
			const myName = gm ?? name.trim();
			await toWorker("main", "setSyncDeviceName", myName);
			const result = await toWorker("main", "joinLeague", {
				code,
				config,
				tid: team.tid,
				name: myName,
				again: gm !== undefined,
			});
			if ("why" in result) {
				showNotification({ type: "error", text: result.why });
				setTid(undefined);
				setJoining(false);
				onTaken();
				return;
			}
			setStoredSync(result.lid, {
				code,
				isHost: false,
				// Its first connect is the league's own room.
				pendingJoin: true,
				firebaseConfig: config,
			});
			await realtimeUpdate([], `/l/${result.lid}`);
		} catch (error) {
			sayFailed(error);
			setJoining(false);
		}
	};

	return (
		<form
			onSubmit={async (event) => {
				event.preventDefault();
				await join();
			}}
		>
			<div className="mb-3">
				<label className="form-label" htmlFor="join-team">
					Pick your team
				</label>
				<JoinTeamHelp />
				<div className="input-group">
					<select
						id="join-team"
						className="form-select"
						required
						disabled={joining}
						value={tid ?? ""}
						onChange={(event) => {
							setTid(Number.parseInt(event.target.value));
						}}
					>
						<option value="" disabled />
						{free.map((t) => (
							<option key={t.tid} value={t.tid}>
								{t.region} {t.name}
							</option>
						))}
						{taken.length > 0 ? (
							<optgroup label="Taken">
								{taken.map((t) => (
									<option key={t.tid} value={t.tid}>
										{t.region} {t.name} ({gmOf(t.tid)})
									</option>
								))}
							</optgroup>
						) : null}
					</select>
					<button
						className="btn btn-light-bordered"
						type="button"
						disabled={joining || free.length === 0}
						onClick={() => {
							setTid(choice(free).tid);
						}}
					>
						Random
					</button>
				</div>
			</div>

			{gm ? null : (
				<NameField name={name} setName={setName} disabled={joining} />
			)}

			<JoinButton joining={joining} />
		</form>
	);
};

// A league's link, opened: which league it is, and its New League form.
const JoinLeague = () => {
	const [invite, setInvite] = useState(() => readInvite(location.hash));
	const [door, setDoor] = useState<Door | "nothing" | undefined>();
	const [problem, setProblem] = useState<string | undefined>();

	// (Another link opened over this one is the same page with another #.)
	useEffect(() => {
		const changed = () => {
			setInvite(readInvite(location.hash));
			setDoor(undefined);
		};
		window.addEventListener("hashchange", changed);
		return () => {
			window.removeEventListener("hashchange", changed);
		};
	}, []);

	const about = typeof door === "object" ? door.about : undefined;
	useTitleBar({
		title: about ? `Join ${about.name}` : "Join League",
		hideNewWindow: true,
	});

	const waiting =
		invite !== undefined &&
		(door === undefined ||
			(typeof door === "object" &&
				(door.download === "none" || door.about === undefined)));

	const look = useEffectEvent(async () => {
		if (!invite) {
			return;
		}
		try {
			const here = await findHere(invite.code);
			if (here) {
				const { lid, syncPart } = here;
				const stored = getStoredSync(lid)!;
				setStoredSync(lid, {
					...stored,
					commissionerKey: invite.commissionerKey ?? stored.commissionerKey,
					deviceKey: invite.deviceKey ?? stored.deviceKey,
				});
				const isViewer = syncPart !== undefined && syncPart.id === undefined;
				await realtimeUpdate(
					[],
					`/l/${lid}${isViewer ? "/multiplayer" : ""}`,
					undefined,
					true,
				);
				return;
			}
			setDoor((await lookIn(invite, door === undefined)) ?? "nothing");
			setProblem(undefined);
		} catch (error) {
			setProblem(error.message);
		}
	});

	useEffect(() => {
		if (!waiting) {
			return;
		}
		void look();
		const timer = setInterval(() => {
			void look();
		}, LOOK_AGAIN_MS);
		return () => {
			clearInterval(timer);
		};
	}, [waiting, invite]);

	let content;
	if (!invite) {
		content = <PasteLink onInvite={setInvite} />;
	} else if (door === "nothing") {
		content = <p className="text-danger">League not found.</p>;
	} else if (!door) {
		content = problem ? (
			<p className="text-danger">{problem}</p>
		) : (
			<p>Loading...</p>
		);
	} else if (door.download === "newer") {
		content = (
			<>
				<p>This league is from a newer version of {GAME_NAME}.</p>
				<button
					type="button"
					className="btn btn-primary"
					onClick={() => {
						location.reload();
					}}
				>
					Update
				</button>
			</>
		);
	} else if (waiting || !about) {
		content = (
			<p>
				Waiting for somebody in this league to open it. Keep this page open.
			</p>
		);
	} else {
		content = door.hasServer ? (
			<JoinServerForm invite={invite} />
		) : (
			<JoinForm
				invite={invite}
				about={about}
				gms={door.gms}
				onTaken={() => {
					setDoor(undefined);
				}}
			/>
		);
	}

	return <div style={{ maxWidth: 400 }}>{content}</div>;
};

export default JoinLeague;
