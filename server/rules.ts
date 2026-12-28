// The rules of a room a server runs: the ones the game's devices use elsewhere
// (public/firestore.rules), and with them what GMs ask of the server and what
// only it may write. Beside each deploy of the site for the setup to put on
// (public/multiplayer_setup.py), and in each build of the server, which puts
// newer ones in the place of older by itself (index.ts).

import { readFile } from "node:fs/promises";

// Up by one with any change to them: a server never puts older ones back.
const VERSION = 4;

const LEAGUES = "    match /leagues/{code} {\n";
const ORDERS = `      // A room its league's server runs, from the moment that has the league. A
      // device of one of its people (server/people.ts) can write what is on
      // screens there, and nothing of the league itself: that takes an order,
      // which the server checks. Anybody else's can write nothing at all.
      function served() {
        return exists(/databases/$(database)/documents/leagues/$(code)/control/host);
      }
      function isOnScreens(docId) {
        return docId in ['liveChat', 'liveWatchers', 'triviaScores', 'lotteryReveal']
          || docId.matches('live(Broadcast|Game)(Data)?[0-9_]*');
      }
      function hasPart() {
        let gms = get(/databases/$(database)/documents/leagues/$(code)/control/gms).data;
        // (With no such list yet, its server is from before there was one.)
        return !('uids' in gms) || request.auth.uid in gms.uids;
      }

      // A device's own page in the list of them, which anybody's in the room can
      // write, a viewer's too: these few words of it and no more.
      function isMember() {
        let member = request.resource.data;
        return member.keys().hasOnly(['id', 'name', 'tid', 'sid', 'fcmToken',
            'updatedAt', 'seenAt', 'viewerAt', 'lastPingAt',
            'gameHold', 'gameHoldAt', 'gameHoldSince', 'gameHoldTid',
            'gameHoldGid'])
          && member.get('id', '') is string && member.get('id', '').size() < 20
          && member.get('name', '') is string && member.get('name', '').size() < 100
          && member.get('fcmToken', '') is string && member.get('fcmToken', '').size() < 1000
          && member.get('tid', 0) is int
          && (member.get('sid', null) == null || member.sid is int)
          && member.get('gameHold', false) is bool
          && member.get('gameHoldTid', 0) is int
          && (member.get('gameHoldGid', null) == null || member.gameHoldGid is int)
          && member.get('updatedAt', request.time) is timestamp
          && member.get('seenAt', request.time) is timestamp
          && member.get('viewerAt', request.time) is timestamp
          && member.get('lastPingAt', request.time) is timestamp
          && member.get('gameHoldAt', request.time) is timestamp
          && member.get('gameHoldSince', request.time) is timestamp;
      }

      // What somebody asks of the league's server (server/calls.ts). Whoever has
      // no part in the league has one thing to ask for, a password in hand, and
      // one place to do it: the next is asked once the last is answered.
      match /orders/{id} {
        function isOrder() {
          return signedIn()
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
        function isAtDoor() {
          return id == 'door_' + request.auth.uid
            && request.resource.data.name in ['password', 'hello']
            && request.resource.data.param.size() < 1000;
        }
        // (Only by whoever's it is: there can be a password in it.)
        allow get: if signedIn()
                   && resource.data.get('uid', request.auth.uid) == request.auth.uid;
        allow create: if isOrder() && (isAtDoor() || hasPart());
        allow update: if isOrder() && isAtDoor()
                      && resource.data.at < request.time - duration.value(2, 's')
                      && (resource.data.answer != null
                        || resource.data.at < request.time - duration.value(2, 'm'));
      }

      // A team's boards (server/google.ts), for its own devices to see. (None yet:
      // that there is none is no secret.)
      match /boards/{tid} {
        allow get: if signedIn()
                   && (resource == null || request.auth.uid in resource.data.uids);
      }

`;

const ON_SCREENS = "(!served() || (isOnScreens(docId) && hasPart()))";

// In each part of a room, what the game's own rules say and what is added.
const SERVED: Record<string, [line: string, only: string][]> = {
	"      allow get: if signedIn();\n": [
		["allow create, update: if signedIn()", "!served()"],
		["allow delete: if signedIn()", "!served()"],
	],
	"      match /control/{docId} {\n": [
		["allow create: if signedIn()", `docId != 'host' && ${ON_SCREENS}`],
		["allow update: if signedIn()", ON_SCREENS],
		["allow delete: if signedIn()", ON_SCREENS],
	],
	"      match /changes/{changeId} {\n": [
		["allow create: if signedIn()", "!served()"],
		["allow delete: if signedIn()", "!served()"],
	],
	"      match /members/{uid} {\n": [
		[
			"allow create, update: if signedIn() && request.auth.uid == uid",
			"(!served() || isMember())",
		],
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
