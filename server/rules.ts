// The rules of a room a server runs: the ones the game's devices use now
// (public/firestore.rules), and with them the moves GMs send the server and what
// only it may write. Beside each deploy of the site for the setup to put on
// (public/multiplayer_setup.py), and in each build of the server, which puts
// newer ones in the place of older by itself (index.ts).

import { readFile } from "node:fs/promises";

// Up by one with any change to them: a server never puts older ones back.
const VERSION = 1;

const LEAGUES = "    match /leagues/{code} {\n";
const ORDERS = `      // A GM's move, for the league's server to play and answer (server/).
      // (\`get\` only: a commissioner's has the key in it.)
      match /orders/{id} {
        allow get: if signedIn();
        allow create: if signedIn()
                      && request.resource.data.keys()
                           .hasOnly(['tid', 'name', 'param', 'key', 'answer', 'at'])
                      && request.resource.data.tid is int
                      && request.resource.data.name is string
                      && request.resource.data.param is string
                      && request.resource.data.param.size() < 900100
                      && request.resource.data.get('key', '') is string
                      && request.resource.data.get('key', '').size() < 100
                      && request.resource.data.answer == null
                      && request.resource.data.at == request.time;
      }

      // Who is in charge of simming, once that is the server, and what it goes
      // by. (It writes them past these rules.)
      function isTheServers(docId) {
        return docId == 'host'
          || (docId == 'authority' && resource != null
              && resource.data.holderId == 'server');
      }

`;
const CONTROL = [
	"allow create: if signedIn() && stampedByMe()",
	"allow update: if signedIn()\n                      && (stampedByMe() || onlyMarksGamesDone(docId))",
	"allow delete: if signedIn();",
];

export const roomRules = async () => {
	const rules = await readFile("public/firestore.rules", "utf8");
	const [before, after, ...more] = rules.split(LEAGUES);
	if (after === undefined || more.length > 0) {
		throw new Error("The rules have no one place for a league's");
	}
	const start = after.indexOf("      match /control/{docId} {\n");
	const end = after.indexOf("      }\n", start);
	let control = after.slice(start, end);
	for (const line of CONTROL) {
		if (start === -1 || control.split(line).length !== 2) {
			throw new Error(`The rules for a room's documents don't have ${line}`);
		}
		control = control.replace(
			line,
			line.replace("if signedIn()", "if signedIn() && !isTheServers(docId)"),
		);
	}
	return `// Online leagues ${VERSION}\n${before}${LEAGUES}${ORDERS}${after.slice(0, start)}${control}${after.slice(end)}`;
};

export const rulesVersion = (rules: string) =>
	Number(/^\/\/ Online leagues (\d+)$/m.exec(rules)?.[1] ?? 0);
