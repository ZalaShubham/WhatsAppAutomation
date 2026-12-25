<script setup lang="ts">
import { ref, computed, watch, onUnmounted } from 'vue'
import { useI18n } from 'vue-i18n'
import Modal from '@/components/oat/Modal.vue'
import { accountsService } from '@/services/api'
import { toast } from '@/lib/toast'
import { getErrorMessage } from '@/lib/api-utils'
import { Grid3X3, Smartphone, Copy, Check, Loader2, RefreshCw, AlertCircle } from '@/lib/icons'

interface WAWebSession {
  account_id: string
  status: string
  qr_code?: string
  qr_data_url?: string
  pairing_code?: string
  phone_number?: string
  push_name?: string
  error?: string
}

const props = defineProps<{
  open: boolean
  accountId?: string
  initialName?: string
}>()

const emit = defineEmits<{
  'update:open': [value: boolean]
  linked: [account: any]
}>()

const { t } = useI18n()

const mode = ref<'qr' | 'phone'>('qr')
const name = ref('')
const phoneNumber = ref('')
const isDefaultIncoming = ref(true)
const isDefaultOutgoing = ref(true)
const autoReadReceipt = ref(false)

const isStarting = ref(false)
const errorMsg = ref('')
const activeAccountId = ref<string | null>(null)
const session = ref<WAWebSession | null>(null)
const copiedCode = ref(false)

let pollTimer: ReturnType<typeof setInterval> | null = null

const isExistingAccount = computed(() => Boolean(props.accountId))

const formattedPairingCode = computed(() => {
  const code = session.value?.pairing_code || ''
  if (code.length === 8 && !code.includes('-')) {
    return `${code.slice(0, 4)}-${code.slice(4)}`
  }
  return code
})

const isShowingChallenge = computed(() => {
  if (!session.value) return false
  return (
    session.value.status === 'qr_ready' ||
    session.value.status === 'pairing_code_ready' ||
    Boolean(session.value.qr_data_url) ||
    Boolean(session.value.pairing_code)
  )
})

function stopPolling() {
  if (pollTimer) {
    clearInterval(pollTimer)
    pollTimer = null
  }
}

function resetState() {
  stopPolling()
  mode.value = 'qr'
  name.value = props.initialName || ''
  phoneNumber.value = ''
  isDefaultIncoming.value = true
  isDefaultOutgoing.value = true
  autoReadReceipt.value = false
  isStarting.value = false
  errorMsg.value = ''
  activeAccountId.value = props.accountId || null
  session.value = null
  copiedCode.value = false
}

watch(
  () => props.open,
  (isOpen) => {
    if (isOpen) {
      resetState()
    } else {
      stopPolling()
    }
  },
)

onUnmounted(() => {
  stopPolling()
})

function handleModeChange(nextMode: 'qr' | 'phone') {
  if (mode.value === nextMode) return
  mode.value = nextMode
  errorMsg.value = ''
  session.value = null
  stopPolling()
}

function startPolling(accountId: string) {
  stopPolling()
  pollTimer = setInterval(async () => {
    if (!props.open) {
      stopPolling()
      return
    }
    try {
      const response = await accountsService.getWhatsAppWebStatus(accountId)
      const data = response.data.data || response.data
      if (data?.session) {
        session.value = data.session
        if (data.session.status === 'connected') {
          stopPolling()
          toast.success(t('accounts.waWebConnectedToast', 'WhatsApp account linked successfully'))
          emit('linked', data.account)
          emit('update:open', false)
        } else if (data.session.status === 'error' && data.session.error) {
          stopPolling()
          errorMsg.value = data.session.error
        }
      }
    } catch {
      // Transient polling errors are retried on the next tick.
    }
  }, 1500)
}

async function startPairing() {
  errorMsg.value = ''
  if (!isExistingAccount.value && !name.value.trim()) {
    errorMsg.value = t('accounts.accountNameRequired', 'Account name is required')
    return
  }
  if (mode.value === 'phone' && !phoneNumber.value.trim()) {
    errorMsg.value = t('accounts.phoneRequired', 'Please enter your WhatsApp number with country code')
    return
  }

  isStarting.value = true
  try {
    const response = await accountsService.pairWhatsAppWeb({
      account_id: activeAccountId.value || props.accountId || undefined,
      name: isExistingAccount.value ? undefined : name.value.trim(),
      mode: mode.value,
      phone_number: mode.value === 'phone' ? phoneNumber.value.trim() : undefined,
      is_default_incoming: isExistingAccount.value ? undefined : isDefaultIncoming.value,
      is_default_outgoing: isExistingAccount.value ? undefined : isDefaultOutgoing.value,
      auto_read_receipt: isExistingAccount.value ? undefined : autoReadReceipt.value,
    })

    const data = response.data.data || response.data
    const pairedId = data?.account?.id || activeAccountId.value || props.accountId
    if (pairedId) {
      activeAccountId.value = pairedId
    }
    if (data?.session) {
      session.value = data.session
      if (data.session.status === 'connected') {
        toast.success(t('accounts.waWebConnectedToast', 'WhatsApp account linked successfully'))
        emit('linked', data.account)
        emit('update:open', false)
        return
      }
    }
    if (pairedId) {
      startPolling(pairedId)
    }
  } catch (e) {
    errorMsg.value = getErrorMessage(e, t('accounts.pairFailed', 'Failed to start WhatsApp pairing'))
  } finally {
    isStarting.value = false
  }
}

async function copyPairingCode() {
  const code = formattedPairingCode.value
  if (!code) return
  try {
    await navigator.clipboard.writeText(code)
    copiedCode.value = true
    toast.success(t('accounts.codeCopied', 'Pairing code copied to clipboard'))
    setTimeout(() => {
      copiedCode.value = false
    }, 2000)
  } catch {
    toast.error(t('common.copyFailed', 'Failed to copy'))
  }
}
</script>

<template>
  <Modal
    :open="open"
    :title="$t('accounts.linkModalTitle', 'Link WhatsApp Account')"
    :description="$t('accounts.linkModalDesc')"
    @update:open="$emit('update:open', $event)"
  >
    <div class="vstack gap-4">
      <!-- Mode selector -->
      <div class="hstack gap-2">
        <button
          type="button"
          class="flex-1"
          :class="mode === 'qr' ? '' : 'outline'"
          :disabled="isStarting"
          @click="handleModeChange('qr')"
        >
          <Grid3X3 :size="16" />
          {{ $t('accounts.pairModeQr', 'Scan QR Code') }}
        </button>
        <button
          type="button"
          class="flex-1"
          :class="mode === 'phone' ? '' : 'outline'"
          :disabled="isStarting"
          @click="handleModeChange('phone')"
        >
          <Smartphone :size="16" />
          {{ $t('accounts.pairModePhone', 'Phone Number') }}
        </button>
      </div>

      <!-- Error alert -->
      <div v-if="errorMsg" role="alert" data-variant="danger" class="hstack gap-2 items-center">
        <AlertCircle :size="16" class="shrink-0" />
        <span class="flex-1">{{ errorMsg }}</span>
      </div>

      <!-- Setup form (shown before challenge or while refreshing) -->
      <div v-if="!isShowingChallenge" class="vstack gap-3">
        <label v-if="!isExistingAccount" data-field>
          <span>{{ $t('accounts.accountName', 'Account name') }} *</span>
          <input
            v-model="name"
            type="text"
            :placeholder="$t('accounts.accountNamePlaceholder', 'e.g., main business line')"
            :disabled="isStarting || Boolean(activeAccountId)"
          />
        </label>

        <label v-if="mode === 'phone'" data-field>
          <span>{{ $t('accounts.phoneWithCountryCode', 'WhatsApp phone number (with country code)') }} *</span>
          <input
            v-model="phoneNumber"
            type="tel"
            :placeholder="$t('accounts.phoneWithCountryCodePlaceholder', 'e.g., +91 9876543210')"
            :disabled="isStarting"
          />
        </label>

        <div v-if="!isExistingAccount && !activeAccountId" class="vstack gap-2">
          <label data-field>
            <span class="hstack justify-between">
              <span>{{ $t('accounts.defaultIncoming', 'Default for incoming messages') }}</span>
              <input v-model="isDefaultIncoming" type="checkbox" role="switch" :disabled="isStarting" />
            </span>
          </label>
          <label data-field>
            <span class="hstack justify-between">
              <span>{{ $t('accounts.defaultOutgoing', 'Default for outgoing messages') }}</span>
              <input v-model="isDefaultOutgoing" type="checkbox" role="switch" :disabled="isStarting" />
            </span>
          </label>
        </div>

        <button
          type="button"
          class="w-full"
          :aria-busy="isStarting"
          :disabled="isStarting"
          @click="startPairing"
        >
          <Loader2 v-if="isStarting" :size="16" class="animate-spin" />
          {{
            isStarting
              ? $t('accounts.generatingLink', 'Connecting...')
              : mode === 'qr'
                ? $t('accounts.generateQr', 'Generate QR Code')
                : $t('accounts.generatePairingCode', 'Get Pairing Code')
          }}
        </button>
      </div>

      <!-- Active QR or Pairing Code View -->
      <div v-else class="vstack gap-3 items-center text-center">
        <template v-if="mode === 'qr' && session?.qr_data_url">
          <div style="background: #ffffff; padding: 14px; border-radius: 12px; display: inline-block;">
            <img
              :src="session.qr_data_url"
              alt="WhatsApp Web QR Code"
              style="width: 224px; height: 224px; display: block;"
            />
          </div>
          <p class="text-light" style="font-size: 0.875rem; margin: 0;">
            {{ $t('accounts.scanQrInstructions') }}
          </p>
        </template>

        <template v-else-if="mode === 'phone' && formattedPairingCode">
          <p class="text-light" style="font-size: 0.875rem; margin: 0;">
            {{ $t('accounts.enterCodeInstructions') }}
          </p>
          <div
            class="hstack items-center gap-3"
            style="padding: 12px 18px; border: 1px solid var(--border); border-radius: 10px; background: var(--card);"
          >
            <code style="font-size: 1.75rem; font-weight: 700; letter-spacing: 0.14em;">
              {{ formattedPairingCode }}
            </code>
            <button type="button" class="outline small" @click="copyPairingCode">
              <Check v-if="copiedCode" :size="14" />
              <Copy v-else :size="14" />
              {{ $t('accounts.copyCode', 'Copy code') }}
            </button>
          </div>
        </template>

        <div class="hstack gap-2 items-center text-light" style="font-size: 0.85rem;">
          <Loader2 :size="14" class="animate-spin" />
          <span>{{ $t('accounts.waitingForScan', 'Waiting for confirmation on your phone...') }}</span>
        </div>

        <button
          type="button"
          class="outline small"
          :aria-busy="isStarting"
          :disabled="isStarting"
          @click="startPairing"
        >
          <RefreshCw :size="14" />
          {{ mode === 'qr' ? $t('accounts.refreshQr', 'Generate new QR') : $t('accounts.generatePairingCode', 'Get Pairing Code') }}
        </button>
      </div>
    </div>
  </Modal>
</template>
