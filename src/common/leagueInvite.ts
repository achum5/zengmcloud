import type { FirebaseConfig } from "./firebaseConfig.ts";
import {
	decodeSyncInvite,
	encodeSyncInvite,
	looksLikeSyncInvite,
} from "./syncInvite.ts";
import { generateRoomCode } from "./roomCode.ts";

// AN ONLINE LEAGUE'S LINK: https://the.game/join#code~project~key~app
//
// Everything another device needs to find the league, in the part of a link a
// browser keeps to itself: opening it tells nobody which league it is, the
// game's own site included. What it says about the project is what every web
// page using one says out loud (firebaseConfig.ts); the code is the key.

export type LeagueInvite = { code: string; config?: FirebaseConfig };

const SEPARATOR = "~";

// A project's web config from what can't be worked out of it. (The app's id
// is 1:<sender>:web:<hash>.)
export const configFrom = (
	projectId: string,
	apiKey: string,
	appId: string,
): FirebaseConfig => ({
	apiKey,
	appId,
	projectId,
	authDomain: `${projectId}.firebaseapp.com`,
	storageBucket: `${projectId}.firebasestorage.app`,
	messagingSenderId: appId.split(":")[1] ?? "",
});

const isPlain = (config: FirebaseConfig) => {
	const plain = configFrom(config.projectId, config.apiKey, config.appId);
	return (Object.keys(plain) as (keyof FirebaseConfig)[]).every(
		(key) => plain[key] === config[key],
	);
};

export const packConfig = ({ projectId, apiKey, appId }: FirebaseConfig) =>
	[projectId, apiKey, appId].join(SEPARATOR);

export const unpackConfig = (packed: string): FirebaseConfig | undefined => {
	const [projectId, apiKey, appId, ...rest] = packed.split(SEPARATOR);
	return projectId && apiKey && appId?.split(":").length === 4 && !rest.length
		? configFrom(projectId, apiKey, appId)
		: undefined;
};

export const inviteLink = (
	origin: string,
	{ code, config }: LeagueInvite,
): string => {
	const hash =
		config === undefined
			? encodeURIComponent(code)
			: isPlain(config)
				? [encodeURIComponent(code), packConfig(config)].join(SEPARATOR)
				: encodeSyncInvite(code, config);
	return `${origin}/join#${hash}`;
};

// What somebody was sent: the link, the message it came in, only the part
// after the #, or a code from before there were links. Undefined for anything
// else.
export const readInvite = (text: string): LeagueInvite | undefined => {
	const trimmed = text.trim();
	const packed = /\/join#(\S+)/.exec(trimmed)?.[1] ?? trimmed.replace(/^#/, "");
	if (packed === "" || /\s/.test(packed)) {
		return;
	}
	if (looksLikeSyncInvite(packed)) {
		try {
			return decodeSyncInvite(packed);
		} catch {
			return;
		}
	}
	// (Another page's link.)
	if (packed.includes("/")) {
		return;
	}
	let code: string;
	const separator = packed.indexOf(SEPARATOR);
	try {
		code = decodeURIComponent(
			separator === -1 ? packed : packed.slice(0, separator),
		);
	} catch {
		return;
	}
	if (code === "") {
		return;
	}
	if (separator === -1) {
		return { code };
	}
	const config = unpackConfig(packed.slice(separator + 1));
	return config && { code, config };
};

// Nobody types a league's code any more, and whoever has it is in: too long
// to guess.
export const newLeagueCode = () => {
	const random = crypto.getRandomValues(new Uint8Array(10));
	return `${generateRoomCode()}-${[...random]
		.map((byte) => (byte % 36).toString(36))
		.join("")}`;
};
