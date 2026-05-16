<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;

class OutboxOffset extends Model
{
    public const CREATED_AT = null;

    protected $primaryKey = 'shard_id';

    public $incrementing = false;

    protected $fillable = [
        'shard_id',
        'last_processed_id',
        'last_processed_txid',
    ];

    protected $casts = [
        'last_processed_id' => 'integer',
        'updated_at' => 'immutable_datetime',
    ];
}
