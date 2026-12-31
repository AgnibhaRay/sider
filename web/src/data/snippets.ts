/* Connection examples shared by the landing pages, the docs and the console. */

export interface Snippet {
  id: string;
  label: string;
  code: string;
}

export interface Endpoint {
  host: string;
  port: number;
  /* Left out for a local server without authentication. */
  token?: string;
}

export function redisCli({ host, port, token }: Endpoint): Snippet {
  const auth = token ? `# Keeps the token out of the process list\n$ export REDISCLI_AUTH=${token}\n\n` : "";
  return {
    id: "redis-cli",
    label: "redis-cli",
    code: `${auth}# Values may hold any bytes, including newlines. This one expires in an hour.
$ redis-cli -h ${host} -p ${port} SET note "$(printf 'line one\\nline two')" EX 3600
$ redis-cli -h ${host} -p ${port} GET note
$ redis-cli -h ${host} -p ${port} TTL note`,
  };
}

export function go({ host, port, token }: Endpoint): Snippet {
  return {
    id: "go",
    label: "Go",
    code: `package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	kv, err := client.New(client.Options{Addr: "${host}:${port}"${token ? `, Token: "${token}"` : ""}})
	if err != nil {
		log.Fatal(err)
	}
	defer kv.Close()

	_, err = kv.Set(ctx, "note", []byte("line one\\nline two"), client.SetOptions{TTL: time.Hour})
	if err != nil {
		log.Fatal(err)
	}
	note, err := kv.Get(ctx, "note") // client.ErrNil if the key does not exist
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s\\n", note)
}`,
  };
}

export function python({ host, port, token }: Endpoint): Snippet {
  return {
    id: "python",
    label: "Python",
    code: `# The driver is one file without dependencies:
# save py-driver.py from the repository as sider.py
from sider import SiderClient

with SiderClient("${host}", ${port}${token ? `, token="${token}"` : ""}) as kv:
    kv.put_with_ttl("note", 3600, "line one\\nline two")
    print(kv.get("note"))
    kv.publish("events", "note changed")`,
  };
}

export function node({ host, port, token }: Endpoint): Snippet {
  return {
    id: "node",
    label: "Node",
    code: `// npm install redis
import { createClient } from "redis";

const kv = createClient({
  url: "redis://${token ? `:${token}@` : ""}${host}:${port}",
  RESP: 2, // version 6 of the package would otherwise insist on RESP3
});
kv.on("error", console.error);
await kv.connect();

await kv.set("note", "line one\\nline two", { EX: 3600 });
console.log(await kv.get("note"));

await kv.close();`,
  };
}

export function java({ host, port, token }: Endpoint): Snippet {
  return {
    id: "java",
    label: "Java",
    code: `// The driver is one file without dependencies: SiderCLI.java in the repository
try (var kv = new SiderCLI.SiderClient("${host}", ${port}${token ? `, "${token}"` : ""})) {
    kv.putWithTtl("note", 3600, "line one\\nline two");
    System.out.println(kv.get("note"));
    kv.publish("events", "note changed");
}`,
  };
}

export function lineProtocol({ host, port, token }: Endpoint): Snippet {
  return {
    id: "netcat",
    label: "netcat",
    code: `# One command per line, so a value cannot contain a newline
$ printf '${token ? `AUTH ${token}\\n` : ""}PUT greeting hello world\\nGET greeting\\n' | nc ${host} ${port}`,
  };
}

export const DOWNLOAD: Snippet = {
  id: "download",
  label: "Download",
  code: `# For a Mac with Apple silicon. Others: darwin_amd64, linux_amd64, linux_arm64
$ BUILD=sider_2.3.0_darwin_arm64
$ curl -LO https://github.com/AgnibhaRay/sider/releases/download/v2.3.0/$BUILD.tar.gz
$ tar xzf $BUILD.tar.gz

# Clients on 127.0.0.1:4000, HTTP on 127.0.0.1:4001
$ ./$BUILD/sider`,
};

export const REPLICAS: Snippet = {
  id: "replicas",
  label: "Several machines",
  code: `# One token for all of them. Copy the file to each machine
$ openssl rand -hex 32 > token

# On db1, which takes the writes
$ ./sider --name db1 --port :4000 --auth-token-file token

# On db2, db3 and so on, which keep a copy
$ ./sider --name db2 --port :4000 --auth-token-file token --replica-of db1:4000

# On any of them: who is there and how far they got
$ export REDISCLI_AUTH=$(cat token)
$ redis-cli -p 4000 REPLICATION STATUS

# If db1 is lost, on db2
$ redis-cli -p 4000 REPLICAOF NO ONE`,
};

export const BUILD_FROM_SOURCE: Snippet = {
  id: "build",
  label: "Build",
  code: `# Needs Go 1.24 or newer and nothing else
$ git clone https://github.com/AgnibhaRay/sider && cd sider
$ go build -o sider main.go

# Clients on 127.0.0.1:4000, HTTP on 127.0.0.1:4001
$ ./sider`,
};

export const DOCKER: Snippet = {
  id: "docker",
  label: "Docker",
  code: `# In a clone of the repository
$ export SIDER_AUTH_TOKEN=$(openssl rand -hex 32)
$ docker compose up -d

# Data is kept in a named volume
$ REDISCLI_AUTH=$SIDER_AUTH_TOKEN redis-cli -p 4000 PING`,
};
