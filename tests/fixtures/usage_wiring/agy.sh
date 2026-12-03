[ "$#" = 2 ] && [ "$1" = --print ] && [ "$2" = /usage ] || exit 41
printf 'agy\n' >> "${0%/*}/../calls"
printf 'Gemini Models\tFive Hour Limit Remaining\t27%%\t2037-02-03T01:02:03Z\n'
