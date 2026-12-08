import { randomUUID } from "node:crypto";
import { SQL } from "bun";

// A PostgreSQL database of a test's own. A Bun test that writes to PostgreSQL writes to a database
// of its own and never to the database a variable of the environment names: that one is the
// server's shared database, which another test binary, another file or another role of the pod
// writes too. The server is the one LEGION_TEST_PG_DSN names, the variable the pod and CI give
// every suite, or DISPATCH_TEST_DATABASE_URL's for a caller that names it: that is the variable
// the Dispatch stack of packages/envoy-client is given. A suite that takes its database from here
// reads neither variable itself.

export type ServerVariable = "LEGION_TEST_PG_DSN" | "DISPATCH_TEST_DATABASE_URL";

export interface OwnDatabase {
  readonly name: string;
  readonly url: string;
  /**
   * Drops the database with force, so a connection a client or a child left open does not keep
   * it on the server. A second call finds nothing to drop.
   */
  drop(): Promise<void>;
}

export function available(variable: ServerVariable = "LEGION_TEST_PG_DSN"): boolean {
  const server = process.env[variable];
  return server !== undefined && server !== "";
}

/**
 * Makes a database of the caller's own on the server `variable` names and returns its name, its
 * URL and its drop. The database is made `strategy file_copy`, a copy of template1's files, as the
 * Go tests' own fixture makes one: it writes no WAL for the copy, and every database made from the
 * pod's or CI's template1 has pgvector.
 *
 * It throws, naming the variable, where the variable is unset or empty or holds no URL, and
 * naming `prefix` where that is not a lowercase letter followed by at most 29 lowercase letters,
 * digits and underscores: the name goes into the statement unquoted and must fit PostgreSQL's 63
 * bytes. Neither refusal prints the server's URL, which carries its password.
 *
 * If creation fails, even while closing the administrative connection after CREATE committed,
 * it attempts to drop that exact owned name before rejecting with the original error. If that
 * cleanup also fails, it rejects with an AggregateError whose `cause` and first error are the
 * original error. Its second error names the database, says its drop failed, and has the drop's
 * error as its `cause`, so Bun's renderer, which prints the member errors and not the aggregate's
 * own message, still names the database.
 */
export async function ownDatabase(
  prefix: string,
  variable: ServerVariable = "LEGION_TEST_PG_DSN"
): Promise<OwnDatabase> {
  if (!/^[a-z][a-z0-9_]{0,29}$/.test(prefix)) {
    throw new TypeError(
      `ownDatabase's prefix ${JSON.stringify(prefix)} is not a lowercase letter followed by at ` +
        "most 29 lowercase letters, digits and underscores"
    );
  }
  const server = process.env[variable];
  if (server === undefined || server === "") {
    throw new Error(
      `${variable} must name the PostgreSQL server a test makes a database of its own on, and ` +
        "it is not set"
    );
  }
  let url: URL;
  try {
    url = new URL(server);
  } catch {
    throw new Error(
      `${variable} holds no URL: a test's own database is given as the server's URL with that ` +
        "database as its path"
    );
  }
  const name = `${prefix}_${randomUUID().replaceAll("-", "")}`;
  url.pathname = `/${name}`;
  const drop = () => onServer(server, `drop database if exists ${name} with (force)`);
  try {
    await onServer(server, `create database ${name} strategy file_copy`);
  } catch (acquisitionError) {
    try {
      await drop();
    } catch (rollbackError) {
      throw new AggregateError(
        [
          acquisitionError,
          new Error(`Dropping owned database ${name} failed after its creation failed`, {
            cause: rollbackError,
          }),
        ],
        `Failed to clean up owned database ${name} after its acquisition failed`,
        { cause: acquisitionError }
      );
    }
    throw acquisitionError;
  }
  return {
    name,
    url: url.toString(),
    drop,
  };
}

async function onServer(server: string, statement: string): Promise<void> {
  const admin = new SQL(server);
  try {
    await admin.unsafe(statement);
  } finally {
    await admin.close();
  }
}
