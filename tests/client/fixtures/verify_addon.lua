-- Executes the project's own addon only. SavedVariables inputs are never executed.
local addon = assert(arg[1])
local event
local output
local currentTime = 1797498000
SlashCmdList = {}
CreateFrame = function()
    return {
        RegisterEvent = function(_, name) assert(name == "ADDON_LOADED") end,
        SetScript = function(_, name, fn)
            assert(name == "OnEvent")
            event = fn
        end,
        UnregisterEvent = function(_, name) assert(name == "ADDON_LOADED") end,
    }
end
GetLocale = function() return "ruRU" end
GetBuildInfo = function() return "1.60.1", "71427", "today", 16001 end
GetServerTime = function() return currentTime end
UnitName = function() return "Synthetic" end
UnitGUID = function() return "Player-TEST-1" end
GetRealmName = function() return "Synthetic Realm" end
UnitFactionGroup = function() return "Alliance", "Альянс" end
GetMoney = function() return 900 end
C_Container = {
    GetContainerNumSlots = function(bag) if bag == 0 then return 2 end return 0 end,
    GetContainerItemInfo = function(_, slot)
        if slot == 1 then return { itemID = 12, stackCount = 3 } end
    end,
}
print = function(value) output = value end
dofile(addon)
event({}, "ADDON_LOADED", "Unrelated")
assert(not SlashCmdList.QUANTCOREFOREVER)
event({ UnregisterEvent = function() end }, "ADDON_LOADED", "QuantCoreForever")
local command = assert(SlashCmdList.QUANTCOREFOREVER)
command("capture")
assert(string.find(output, "Снимок", 1, true))
local snapshot = QuantCoreExportV1
assert(snapshot.schema_version == 1)
assert(snapshot.capture_seq == 1 and snapshot.captured_at == currentTime)
assert(snapshot.character.realm == "Synthetic Realm")
assert(snapshot.character.faction == "Alliance")
assert(snapshot.wallet_copper == "900")
assert(snapshot.bags[1].slots[2].state == "unknown")
assert(snapshot.coverage == "partial_bags")
GetServerTime = nil
command("capture")
assert(QuantCoreExportV1 == snapshot)
GetServerTime = function() return currentTime + 1 end
GetMoney = nil
C_Container = nil
command("capture")
assert(QuantCoreExportV1.capture_seq == 2)
assert(QuantCoreExportV1.wallet_copper == nil)
assert(#QuantCoreExportV1.bags == 0)

GetLocale = function() return "enUS" end
command("status")
assert(string.find(output, "Last captured", 1, true))

-- Serialize the genuine staged table in the restricted SavedVariables grammar.
local function quote(value)
    return string.format("%q", value)
end
local function serialize(value)
    if type(value) == "string" then return quote(value) end
    if type(value) ~= "table" then return tostring(value) end
    local pairsAsText = {}
    for key, child in pairs(value) do
        pairsAsText[#pairsAsText + 1] = "[" .. serialize(key) .. "] = " .. serialize(child)
    end
    table.sort(pairsAsText)
    return "{\n" .. table.concat(pairsAsText, ",\n") .. "\n}"
end
if arg[2] == "synthetic" then
    snapshot.synthetic = true
    snapshot.time_basis = "synthetic"
end
io.write("QuantCoreExportV1 = ", serialize(snapshot), "\n")
