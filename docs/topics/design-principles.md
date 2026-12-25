# Design Principles

What follows are the ideas behind py-interceptors. When we have to choose between two ways of doing
something, these are what we choose with.

## Explore freely, fail early

You should be able to put things together in ways that we didn't think of, and find out quickly
whether they work. So we try to never leave you with a workflow that hangs or quietly does the wrong
thing. In order of preference:

1. **It just works.** Policies nest in any combination and at any depth.
2. **It fails before it runs**, when `compile` can see that the pieces don't fit.
3. **It warns, and you decide**, when something is usually a mistake but could be what you want. A
   `PlacementWarning` can be silenced, or turned into an error.
4. **It fails with a way forward.** An error should say what to write instead.

There are a few things that we can't catch. Those are [written down](guarantees.md#not-guaranteed).

## Placement is a choice, not a rewrite

Where a step runs is a property of the chain, and not of the step. An interceptor written for a script
can move to a pool, or behind an async route, with one `.on(...)`.

## Explicit over magic

We never look for your interceptors in a folder, or give a step something it didn't ask for. There is
no global registry and no configuration file. If you want to know what a workflow does, read the chain.

This also means that we say no to some conveniences. When a feature would need a setting to explain
when it applies, we'd rather show you how to write it yourself.

## Promises we can keep

A guarantee is only worth something if it's tested. Every promise in [Guarantees](guarantees.md) names
the test that holds us to it, and the page lists what we *don't* promise as well.

## Just Python

An interceptor is a class, a chain is an immutable value, and an error is an exception. There are no
runtime dependencies. When you need to do something that we don't support, write it in plain Python,
and use as much of py-interceptors around it as is useful.
