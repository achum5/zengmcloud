// The rules of a room a server runs: the ones the game's devices use elsewhere
// (public/firestore.rules), and with them what GMs ask of the server and what
// only it may write. Beside each deploy of the site for the setup to put on
// (public/multiplayer_setup.py), and in each build of the server, which puts
// newer ones in the place of older by itself (index.ts).

import { readFile } from "node:fs/promises";

// Up by one with any change to them: a server never puts older ones back.
const VERSION = 2;

const LEAGUES = "    match /leagues/{code} {\n";
const ORDERS = `      // A room its league's server runs, from the moment that has the league. Its
      // device can write what is on GMs' screens there and nothing of the
      // league itself: that takes an order, which the server checks.
      function served() {
        return exists(/databases/$(database)/documents/leagues/$(code)/control/host);
      }
      function isOnScreens(docId) {
        return docId in ['liveChat', 'liveWatchers', 'triviaScores', 'lotteryReveal']
          || docId.matches('live(Broadcast|Game)(Data)?[0-9_]*');
      }

      // What somebody asks of the league's server (server/calls.ts).
      // (\`get\` only: it has their key in it.)
      match /orders/{id} {
        allow get: if signedIn();
        allow create: if signedIn()
                      && request.resource.data.keys()
                           .hasOnly(['tid', 'name', 'param', 'key', 'uid', 'answer', 'at'])
                      && request.resource.data.tid is int
                      && request.resource.data.name is string
                      && request.resource.data.param is string
                      && request.resource.data.param.size() < 900100
                      && request.resource.data.get('key', '') is string
                      && request.resource.data.get('key', '').size() < 100
                      && request.resource.data.get('uid', request.auth.uid) == request.auth.uid
                      && request.resource.data.answer == null
                      && request.resource.data.at == request.time;
      }

`;

// In each part of a room, what the game's own rules say and what is added.
const SERVED: Record<string, [line: string, only: string][]> = {
	"      allow get: if signedIn();\n": [
		["allow create, update: if signedIn()", "!served()"],
		["allow delete: if signedIn()", "!served()"],
	],
	"      match /control/{docId} {\n": [
		[
			"allow create: if signedIn()",
			"docId != 'host' && (isOnScreens(docId) || !served())",
		],
		["allow update: if signedIn()", "(isOnScreens(docId) || !served())"],
		["allow delete: if signedIn()", "(isOnScreens(docId) || !served())"],
	],
	"      match /changes/{changeId} {\n": [
		["allow create: if signedIn()", "!served()"],
		["allow delete: if signedIn()", "!served()"],
	],
	"      match /members/{uid} {\n": [
		["allow delete: if signedIn()", "(request.auth.uid == uid || !served())"],
	],
	"      match /notifications/{notificationId} {\n": [
		["allow create: if signedIn()", "!served()"],
		["allow delete: if signedIn()", "!served()"],
	],
};

export const roomRules = async () => {
	const rules = await readFile("public/firestore.rules", "utf8");
	const [before, room, ...more] = rules.split(LEAGUES);
	if (room === undefined || more.length > 0) {
		throw new Error("The rules have no one place for a league's");
	}
	let after = room;
	for (const [part, lines] of Object.entries(SERVED)) {
		let from = after.indexOf(part);
		for (const [line, only] of lines) {
			const at = from === -1 ? -1 : after.indexOf(line, from);
			const end = after.indexOf("match /", from + part.length);
			if (at === -1 || at > end) {
				throw new Error(`The rules don't have ${line} after ${part}`);
			}
			from = at;
			const upTo = at + line.length;
			after = `${after.slice(0, upTo)} && ${only}${after.slice(upTo)}`;
		}
	}
	return `// Online leagues ${VERSION}\n${before}${LEAGUES}${ORDERS}${after}`;
};

export const rulesVersion = (rules: string) =>
	Number(/^\/\/ Online leagues (\d+)$/m.exec(rules)?.[1] ?? 0);
