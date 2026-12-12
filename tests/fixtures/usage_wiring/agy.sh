[ "$#" = 4 ] && [ "$1" = --print-timeout ] && [ "$2" = 15s ] && [ "$3" = --print ] && [ "$4" = /usage ] || exit 41
printf 'agy\n' >> "${0%/*}/../calls"
printf 'Gemini Models\tFive Hour Limit Remaining\t27%%\t2037-02-03T01:02:03Z\n'
