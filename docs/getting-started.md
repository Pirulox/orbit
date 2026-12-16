# Getting started

ORBIT runs agents written in Python and coordinates them through a PostgreSQL database. This version is for evaluation, not for production.

> **Security warning:** there is no sandbox. ORBIT only checks calls made through its Tool Runtime, and Python code can bypass it. Run only agents and tools that you trust.

## 1. Install

You need [uv](https://docs.astral.sh/uv/), Python 3.12 or later and PostgreSQL. Follow the [setup steps](development.md#setup), which create the databases and the `.env` file. Then check that this works:

```
uv run --env-file .env orbit tasks
```

It should print `No tasks`.

## 2. Run the demo

```
uv run --env-file .env python examples/demo.py
```

Three workers process ten tasks that edit a few files. Several tasks want the same file, and the last two depend on the others. After two tasks finish, the demo kills a worker. About ten seconds later, when its lease expires, another worker continues its task.

It ends by checking that no line was lost or repeated. The tasks stay in the database, so you can inspect them:

```
uv run --env-file .env orbit tasks
uv run --env-file .env orbit show TASK_ID
```

## 3. Write an agent

Save this as `hello.py`:

```python
from orbit import App, Session, Tool, ToolCall


def greet(call: ToolCall) -> str:
    return f"Hello, {call.input['name']}"


async def greeter(session: Session) -> str:
    if not session.history:
        await session.call("greet", {"name": session.claim.payload["name"]})
    return session.history[0].result


app = App(
    agents={"greeter": greeter},
    tools=[Tool("greet", greet, resources=lambda input: {}, tool_class="read_only")],
    allowed={"greeter": ["greet"]},
)
```

- An **agent** is an `async` function that receives a session and returns the result of the task. `session.history` contains the calls already completed, also by earlier attempts: use it to continue instead of starting again.
- A **tool** is a function that acts on the outside world. Agents must use `session.call` for every effect.
- **`allowed`** lists the tools that each type of agent may use.

Save this as `create.py`:

```python
import os

from orbit import TaskStore, run


async def main() -> None:
    async with TaskStore.connect(os.environ["ORBIT_DATABASE_URL"]) as store:
        task = await store.create("greeter", {"name": "Ann"})
        print(task.id)


run(main())
```

Create the task, and start a worker in another terminal:

```
uv run --env-file .env python create.py
uv run --env-file .env orbit worker hello:app
```

You can start several workers. Ctrl+C lets a worker finish its current task.

## 4. Choose the right tool class

The class says what to do if a call is interrupted and nobody knows whether it took effect:

| Class | Use it when | After an interruption |
|---|---|---|
| `read_only` | It changes nothing | It is repeated |
| `idempotent` | Doing it twice is the same as doing it once | It is repeated with the same `call.idempotency_key` |
| `unsafe` (default) | Anything else, such as sending an email | The task waits for a person |

If a tool fails and you know that it left no effects, raise `ToolError`: the agent sees the failure and can continue. Any other exception counts as an unknown outcome.

## 5. Share resources

Tasks declare what they use, and ORBIT never runs two that conflict:

```python
await store.create("editor", payload, resources={"file:docs/a.md": "exclusive"})
```

`shared` is for reading and `exclusive` for writing. Locking `file:docs` also covers everything below it. The `resources` function of each tool says what a call uses, and the call is rejected if its task did not declare it. Keys are compared as plain text, so always write the same resource in the same way.

## 6. Resolve reviews

Find the tasks that wait for a person, and see what they were doing:

```
uv run --env-file .env orbit tasks --state needs_review
uv run --env-file .env orbit show TASK_ID
```

Check whether the call took effect, and then run one of these:

```
uv run --env-file .env orbit resolve TASK_ID happened --result "{}"
uv run --env-file .env orbit resolve TASK_ID not-happened
uv run --env-file .env orbit resolve TASK_ID fail --note "wrong address"
```

With `happened`, pass the result that the agent expects from the call, as JSON. To stop a task in any other state, use `orbit cancel TASK_ID`.
