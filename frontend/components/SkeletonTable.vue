<script setup lang="ts">
// Table-shaped skeleton placeholder shown while an in-view (client-side) fetch
// resolves, so the layout doesn't jump from blank to full. Matches the .card /
// .table-wrapper styling used by the real tables.
withDefaults(defineProps<{
  rows?: number
  cols?: number
}>(), {
  rows: 5,
  cols: 5,
})
</script>

<template>
  <div class="card" role="status" aria-busy="true" aria-label="Loading">
    <div class="table-wrapper">
      <table>
        <thead>
          <tr>
            <th v-for="c in cols" :key="`h-${c}`">
              <div class="skeleton h-3" :style="{ width: c === 1 ? '40%' : '60%' }" />
            </th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="r in rows" :key="`r-${r}`">
            <td v-for="c in cols" :key="`c-${r}-${c}`">
              <div
                class="skeleton h-4"
                :style="{ width: `${40 + ((r * c * 17) % 50)}%` }"
              />
            </td>
          </tr>
        </tbody>
      </table>
    </div>
    <span class="sr-only">Loading…</span>
  </div>
</template>
