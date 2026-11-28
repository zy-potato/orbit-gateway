#include "event.hpp"

#include <algorithm>
#include <array>

#include <nlohmann/json.hpp>

#include "protocol.hpp"

namespace gs {
namespace {

using nlohmann::json;

constexpr std::array<std::string_view, 4> kEventTypes = {"dm", "notify", "meet", "signal"};
constexpr std::array<std::string_view, 3> kRefKeys = {"convId", "roomId", "signalId"};

std::optional<json> parseObject(std::string_view payload) {
  if (payload.empty() || payload.size() > kMaxEventBytes) return std::nullopt;
  auto j = json::parse(payload, nullptr, /*allow_exceptions=*/false);
  if (!j.is_object()) return std::nullopt;
  const auto v = j.find("v");
  if (v == j.end() || !v->is_number_integer() || v->get<long long>() != 1) return std::nullopt;
  return j;
}

}  // namespace

std::optional<Event> parseEvent(std::string_view payload) {
  try {
    const auto j = parseObject(payload);
    if (!j) return std::nullopt;

    const auto type = j->find("type");
    if (type == j->end() || !type->is_string()) return std::nullopt;
    const auto& typeStr = type->get_ref<const std::string&>();
    if (std::find(kEventTypes.begin(), kEventTypes.end(), typeStr) == kEventTypes.end()) return std::nullopt;

    const auto to = j->find("to");
    if (to == j->end() || !to->is_array() || to->empty() || to->size() > kMaxRecipients) return std::nullopt;
    Event ev;
    ev.to.reserve(to->size());
    for (const auto& item : *to) {
      if (!item.is_string()) return std::nullopt;
      const auto& id = item.get_ref<const std::string&>();
      if (!protocol::isUuidLike(id)) return std::nullopt;
      if (std::find(ev.to.begin(), ev.to.end(), id) == ev.to.end()) ev.to.push_back(id);
    }

    // 下行帧手工拼装：所有值都已通过枚举/UUID 字符集白名单，不需要任何转义，也不会夹带未知字段
    std::string frame;
    frame.reserve(160);
    frame += R"({"t":"evt","type":")";
    frame += typeStr;
    frame += R"(","ref":{)";
    bool first = true;
    if (const auto ref = j->find("ref"); ref != j->end() && ref->is_object()) {
      for (const auto key : kRefKeys) {
        const auto it = ref->find(std::string{key});
        if (it == ref->end() || !it->is_string()) continue;
        const auto& id = it->get_ref<const std::string&>();
        if (!protocol::isUuidLike(id)) continue;  // 非法 ID 静默丢弃该字段，前端按空 ref 全量拉取
        if (!first) frame += ',';
        first = false;
        frame += '"';
        frame += key;
        frame += R"(":")";
        frame += id;
        frame += '"';
      }
    }
    frame += "}}";
    ev.frame = std::move(frame);
    return ev;
  } catch (...) {
    return std::nullopt;
  }
}

std::optional<Kick> parseKick(std::string_view payload) {
  try {
    const auto j = parseObject(payload);
    if (!j) return std::nullopt;
    Kick k;
    if (const auto u = j->find("u"); u != j->end()) {
      if (!u->is_string() || !protocol::isUuidLike(u->get_ref<const std::string&>())) return std::nullopt;
      k.userId = u->get<std::string>();
    }
    if (const auto s = j->find("s"); s != j->end()) {
      if (!s->is_string() || !protocol::isHex64(s->get_ref<const std::string&>())) return std::nullopt;
      k.sessionHash = s->get<std::string>();
    }
    if (!k.userId && !k.sessionHash) return std::nullopt;
    return k;
  } catch (...) {
    return std::nullopt;
  }
}

}  // namespace gs
