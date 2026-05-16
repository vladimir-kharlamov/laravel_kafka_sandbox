<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Factories\HasFactory;
use Illuminate\Database\Eloquent\Model;

class OutboxMessage extends Model
{
    use HasFactory;

    public const UPDATED_AT = null;

    protected $fillable = [
        'event_id',
        'shard_id',
        'topic',
        'key',
        'partitioning_key',
        'event_type',
        'aggregate_type',
        'aggregate_id',
        'schema_version',
        'payload',
        'headers',
        'txid',
        'occurred_at',
    ];

    protected $casts = [
        'payload' => 'array',
        'headers' => 'array',
        'occurred_at' => 'immutable_datetime',
        'created_at' => 'immutable_datetime',
    ];
}
