<script setup lang="ts">
import { ref, computed } from 'vue'
import { RouterLink, useRoute } from 'vue-router'
import { useAuthStore } from '@/stores/auth'
import { ChevronLeft, ChevronRight } from '@/lib/icons'
import { navigationSections, settingsSections } from './navigation'

/** Grouped menu shown beside every Settings page (replaces the sidebar sub-list). */
const route = useRoute()
const authStore = useAuthStore()

const settingsItems = navigationSections.flatMap(s => s.items).find(i => i.path === '/settings')?.children ?? []

const groups = computed(() => settingsSections
  .map(g => ({
    label: g.label,
    items: g.paths
      .map(p => settingsItems.find(i => i.path === p))
      .filter((i): i is NonNullable<typeof i> => !!i && (!i.permission || authStore.hasPermission(i.permission, 'read'))),
  }))
  .filter(g => g.items.length > 0))

const SETTINGS_NAV_COLLAPSED_KEY = 'whatomate_settings_nav_collapsed'
const settingsNavCollapsed = ref(localStorage.getItem(SETTINGS_NAV_COLLAPSED_KEY) === 'true')
const toggleSettingsNavCollapsed = () => {
  settingsNavCollapsed.value = !settingsNavCollapsed.value
  localStorage.setItem(SETTINGS_NAV_COLLAPSED_KEY, String(settingsNavCollapsed.value))
}

const isCurrent = (path: string) =>
  path === '/settings' ? route.path === '/settings' : route.path === path || route.path.startsWith(`${path}/`)
</script>

<template>
  <nav data-subnav :data-subnav-collapsed="settingsNavCollapsed || undefined" :aria-label="$t('nav.settingsMenu')">
    <div class="subnav-header">
      <button
        type="button"
        class="ghost icon small"
        data-subnav-collapse-btn
        :aria-label="settingsNavCollapsed ? 'Expand settings menu' : 'Collapse settings menu'"
        :aria-expanded="!settingsNavCollapsed"
        :title="settingsNavCollapsed ? 'Expand settings menu' : 'Collapse settings menu'"
        @click="toggleSettingsNavCollapsed"
      >
        <ChevronRight v-if="settingsNavCollapsed" :size="16" aria-hidden="true" />
        <ChevronLeft v-else :size="16" aria-hidden="true" />
      </button>
    </div>
    <template v-for="g in groups" :key="g.label">
      <small>{{ $t(g.label) }}</small>
      <RouterLink
        v-for="item in g.items"
        :key="item.path"
        :to="item.path"
        :aria-current="isCurrent(item.path) ? 'page' : undefined"
        :title="settingsNavCollapsed ? $t(item.name) : undefined"
      >
        <component :is="item.icon" :size="16" aria-hidden="true" />
        <span>{{ $t(item.name) }}</span>
      </RouterLink>
    </template>
  </nav>
</template>
