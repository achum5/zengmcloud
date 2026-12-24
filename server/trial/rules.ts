// node server/trial/rules.ts OUT: the room rules the game's devices use now
// (public/firestore.rules), and with them what a room with a server needs: the
// moves GMs send it, and what only it may write.

import { readFile, writeFile } from "node:fs/promises";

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
await writeFile(
	process.argv[2]!,
	`${before}${LEAGUES}${ORDERS}${after.slice(0, start)}${control}${after.slice(end)}`,
);
