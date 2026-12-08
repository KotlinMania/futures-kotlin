// port-lint: source task/spawn.rs
package io.github.kotlinmania.futures.util.task.spawn

import io.github.kotlinmania.futures.task.LocalSpawn
import io.github.kotlinmania.futures.task.Spawn

/**
 * Extension trait for `Spawn`.
 */
public interface SpawnExt : Spawn

/**
 * Extension trait for `LocalSpawn`.
 */
public interface LocalSpawnExt : LocalSpawn
