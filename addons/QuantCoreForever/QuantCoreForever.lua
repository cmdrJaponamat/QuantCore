local ADDON, VERSION = "QuantCoreForever", "0.1.0"
local messages = {
    en = {
        usage = "/quantcore capture to collect a snapshot, /quantcore status to inspect it.",
        saved = "Snapshot prepared in memory. Reload or log out normally to write it to disk.",
        unavailable = "Character, build, or server time is unavailable. The old snapshot is kept.",
        status = "Last captured at server Unix time %s. Coverage: %s. Copper: %s.",
        empty = "No snapshot has been prepared.",
        full = "observed bags", partial = "partial bags", unknown = "unknown",
    },
    ru = {
        usage = "/quantcore capture — сделать снимок, /quantcore status — посмотреть состояние.",
        saved = "Снимок в памяти. Сделайте /reload или штатно выйдите, чтобы записать его на диск.",
        unavailable = "Персонаж, сборка или время сервера недоступны. Прежний снимок сохранён.",
        status = "Время снимка на сервере (Unix): %s. Охват: %s. Медь: %s.",
        empty = "Снимок ещё не сделан.",
        full = "наблюдаемые сумки", partial = "неполные сумки", unknown = "неизвестно",
    },
}

local function optional(fn, ...)
    if type(fn) ~= "function" then return nil end
    local ok, a, b, c, d = pcall(fn, ...)
    if ok then return a, b, c, d end
    return nil
end

local function text(value)
    return type(value) == "string" and value ~= "" and value or nil
end

local function integer(value, low, high)
    return type(value) == "number" and value >= low and value <= high
        and value == math.floor(value)
end

local function locale()
    return messages[optional(GetLocale) == "ruRU" and "ru" or "en"]
end

local function bags()
    local containers = type(C_Container) == "table" and C_Container or {}
    local result, allKnown = {}, true
    -- Fixed scope of contract v1: backpack and four equipped bag positions.
    for bag = 0, 4 do
        local count = optional(containers.GetContainerNumSlots, bag)
        if integer(count, 1, 100) then
            local slots = {}
            for slot = 1, count do
                local info = optional(containers.GetContainerItemInfo, bag, slot)
                -- A nil result may be a loading gap. Keep it explicitly unknown.
                local item = { slot = slot, state = "unknown" }
                if type(info) == "table" and integer(info.itemID, 1, 2147483647)
                        and integer(info.stackCount, 1, 2147483647) then
                    item.state = "item"
                    item.item_id = info.itemID
                    item.quantity = info.stackCount
                else
                    allKnown = false
                end
                slots[slot] = item
            end
            result[#result + 1] = { bag_id = bag, slot_count = count, slots = slots }
        else
            allKnown = false
        end
    end
    return result, allKnown
end

local function capture()
    local labels = locale()
    local guid = text(optional(UnitGUID, "player"))
    local name = text(optional(UnitName, "player"))
    local realm = text(optional(GetRealmName))
    local faction = optional(UnitFactionGroup, "player")
    if faction ~= "Alliance" and faction ~= "Horde" and faction ~= "Neutral" then
        faction = nil
    end
    local version, build, _, interface = optional(GetBuildInfo)
    local capturedAt = optional(GetServerTime)
    if not guid or not name or not realm or not text(version) or not text(build)
            or not integer(interface, 1, 999999) or not integer(capturedAt, 1, 4102444800) then
        print(labels.unavailable)
        return
    end
    local previous = QuantCoreExportV1
    local seq = type(previous) == "table" and previous.capture_seq or 0
    if not integer(seq, 0, 2147483646) then
        print(labels.unavailable)
        return
    end
    seq = seq + 1
    local records, allKnown = bags()
    local money = optional(GetMoney)
    local copper
    if integer(money, 0, 9007199254740991) then copper = string.format("%.0f", money) end
    QuantCoreExportV1 = {
        schema_version = 1, synthetic = false, game_product = "wowf",
        game_version = version, game_build = build, game_interface = interface,
        addon_version = VERSION, capture_kind = "personal_snapshot", time_basis = "server",
        capture_id = string.format("capture-%d-%d", capturedAt, seq),
        capture_seq = seq, captured_at = capturedAt,
        character = { character_ref_local = guid, name = name, realm = realm, faction = faction },
        coverage = allKnown and "observed_bags" or "partial_bags",
        wallet_copper = copper, bags = records, complete_record = true,
    }
    print(labels.saved)
end

local function command(message)
    local labels = locale()
    local sub = string.lower(string.match(message or "", "^%s*(%S+)") or "")
    if sub == "capture" then
        capture()
    elseif sub == "status" then
        local stored = QuantCoreExportV1
        if type(stored) ~= "table" or not stored.complete_record then
            print(labels.empty)
        else
            local coverage = stored.coverage == "observed_bags" and labels.full or labels.partial
            print(string.format(labels.status, tostring(stored.captured_at),
                coverage, tostring(stored.wallet_copper or labels.unknown)))
        end
    else
        print(labels.usage)
    end
end

local frame = CreateFrame("Frame")
frame:RegisterEvent("ADDON_LOADED")
frame:SetScript("OnEvent", function(self, event, name)
    if event ~= "ADDON_LOADED" or name ~= ADDON then return end
    SLASH_QUANTCOREFOREVER1 = "/quantcore"
    SlashCmdList.QUANTCOREFOREVER = command
    self:UnregisterEvent("ADDON_LOADED")
end)
