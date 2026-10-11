#pragma once

#include <Parsers/IAST.h>

namespace Poco::JSON { class Object; }

namespace DB
{

class ASTFunction;

/** name BY expr TYPE typename(args) GRANULARITY int [TTL expr] in create query
  */
class ASTIndexDeclaration : public IAST
{
public:
    static constexpr auto DEFAULT_INDEX_GRANULARITY = 1uz;
    static constexpr auto DEFAULT_TEXT_INDEX_GRANULARITY = 100'000'000uz;
    static constexpr auto DEFAULT_VECTOR_SIMILARITY_INDEX_GRANULARITY = 100'000'000uz;

    ASTIndexDeclaration() : granularity(0) {}
    ASTIndexDeclaration(ASTPtr expression, ASTPtr type, const String & name_);

    String name;
    UInt64 granularity = DEFAULT_INDEX_GRANULARITY;
    bool part_of_create_index_query = false;
    /// The TTL expression is the last child. The type is optional, so the position alone doesn't identify it.
    bool has_ttl = false;

    /** Get the text that identifies this element. */
    String getID(char) const override { return "Index"; }

    ASTPtr clone() const override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr getExpression() const;
    boost::intrusive_ptr<ASTFunction> getType() const;

    /// Parts where this expression is in the past for all rows don't store the index.
    ASTPtr getTTL() const;
    /// `nullptr` removes the TTL.
    void setTTL(ASTPtr ttl);

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;

private:
    static constexpr size_t expression_idx = 0;
    static constexpr size_t type_idx = 1;
};

class ASTFunction;
UInt64 getSecondaryIndexGranularity(const boost::intrusive_ptr<ASTFunction> & type, const ASTPtr & granularity);

}
